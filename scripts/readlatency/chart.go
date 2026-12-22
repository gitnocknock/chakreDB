package main

import (
	"fmt"
	"html"
	"math"
	"slices"
	"strings"
)

// Series colors are the first three slots of a categorical palette that is
// checked for color-vision deficiency as a set on a white surface. Orange
// and aqua are below 3:1 contrast on white, so every row also carries its
// mode as a text label.
var (
	modeOrder = []string{"strong", "causal", "eventual"}
	modeColor = map[string]string{"strong": "#257de0", "causal": "#f47230", "eventual": "#00b894"}
)

const (
	inkPrimary   = "#191919"
	inkSecondary = "#666666"
	gridColor    = "#e7e7e7"
	axisColor    = "#c2c2c2"
	fontFamily   = `system-ui, -apple-system, 'Segoe UI', Helvetica, Arial, sans-serif`
)

// render draws the report as a static SVG: read latency per region and
// consistency level on the left, and the share of reads that missed the
// write just made on the right. Each panel has its own axis.
func render(rep *Report) string {
	var regions []string
	cells := map[[2]string]Cell{}
	for _, c := range rep.Results {
		if !slices.Contains(regions, c.Region) {
			regions = append(regions, c.Region)
		}
		cells[[2]string{c.Region, c.Mode}] = c
	}

	const (
		W          = 880.0
		left       = 24.0
		modeLabelX = 180.0
		ax0, ax1   = 196.0, 600.0
		bx0, bx1   = 650.0, 820.0
		rowH       = 20.0
		groupGap   = 14.0
		y0         = 150.0
	)
	groupH := rowH * float64(len(modeOrder))
	y1 := y0 + float64(len(regions))*groupH + float64(len(regions)-1)*groupGap
	H := y1 + 120

	maxP95 := 0.0
	for _, c := range rep.Results {
		maxP95 = max(maxP95, c.P95)
	}
	step := 50.0
	top := math.Max(step, math.Ceil(maxP95/step)*step)
	if top/step > 8 {
		step = 100
		top = math.Max(step, math.Ceil(maxP95/step)*step)
	}
	xa := func(ms float64) float64 { return ax0 + (ax1-ax0)*ms/top }
	xb := func(pct float64) float64 { return bx0 + (bx1-bx0)*pct/100 }
	rowY := func(g, m int) float64 { return y0 + float64(g)*(groupH+groupGap) + float64(m)*rowH + rowH/2 }

	var b strings.Builder
	p := func(format string, a ...any) { fmt.Fprintf(&b, format+"\n", a...) }
	text := func(x, y, size float64, weight int, color, anchor, s string) {
		p(`<text x="%.1f" y="%.1f" font-size="%.1f" font-weight="%d" fill="%s" text-anchor="%s">%s</text>`,
			x, y, size, weight, color, anchor, html.EscapeString(s))
	}

	p(`<svg xmlns="http://www.w3.org/2000/svg" width="%.0f" height="%.0f" viewBox="0 0 %.0f %.0f" font-family="%s" role="img" aria-labelledby="t d">`,
		W, H, W, H, fontFamily)
	p(`<title id="t">Reading back your own write at each consistency level</title>`)
	p(`<desc id="d">%s</desc>`, html.EscapeString(describe(rep, regions, cells)))
	p(`<rect x="0.5" y="0.5" width="%.0f" height="%.0f" rx="10" fill="#ffffff" stroke="rgba(11,11,11,0.10)"/>`, W-1, H-1)

	// Title, subtitle and legend.
	minLat, maxLat := math.MaxInt, 0
	for _, v := range rep.LatencyMs {
		minLat, maxLat = min(minLat, v), max(maxLat, v)
	}
	text(left, 38, 18, 600, inkPrimary, "start", "Reading back your own write at each consistency level")
	text(left, 62, 13, 400, inkSecondary, "start",
		"A client in each region writes a key, then reads it straight back. Same cluster as chakredb demo --latency:")
	text(left, 80, 13, 400, inkSecondary, "start", fmt.Sprintf(
		"%d nodes, %d shards, %d replicas per shard across %d regions, %d–%d ms of simulated one-way delay between regions.",
		rep.Nodes, rep.Shards, rep.Replicas, len(regions), minLat, maxLat))
	lx := left
	for _, m := range modeOrder {
		p(`<circle cx="%.1f" cy="104" r="4.5" fill="%s"/>`, lx+5, modeColor[m])
		text(lx+15, 108.5, 12.5, 400, inkSecondary, "start", m)
		lx += 30 + 7*float64(len(m))
	}

	// Panel headers.
	text(ax0, y0-18, 12.5, 600, inkSecondary, "start", "Read latency (ms): dot is the median, line runs to p95")
	text(bx0, y0-18, 12.5, 600, inkSecondary, "start", "Reads that missed your own write")

	// Gridlines and axis labels.
	for t := 0.0; t <= top+1e-9; t += step {
		color := gridColor
		if t == 0 {
			color = axisColor
		}
		p(`<line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" stroke="%s" stroke-width="1"/>`, xa(t), y0-6, xa(t), y1, color)
		text(xa(t), y1+18, 11.5, 400, inkSecondary, "middle", fmt.Sprintf("%.0f", t))
	}
	for pct := 0.0; pct <= 100; pct += 25 {
		color := gridColor
		if pct == 0 {
			color = axisColor
		}
		p(`<line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" stroke="%s" stroke-width="1"/>`, xb(pct), y0-6, xb(pct), y1, color)
		if int(pct)%50 == 0 {
			text(xb(pct), y1+18, 11.5, 400, inkSecondary, "middle", fmt.Sprintf("%.0f%%", pct))
		}
	}
	for g := 1; g < len(regions); g++ {
		y := y0 + float64(g)*(groupH+groupGap) - groupGap/2
		p(`<line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" stroke="%s" stroke-width="1"/>`, left, y, W-left, y, gridColor)
	}

	// Rows.
	for g, region := range regions {
		text(left, rowY(g, 1)+4.5, 13, 600, inkPrimary, "start", region)
		for m, mode := range modeOrder {
			c, ok := cells[[2]string{region, mode}]
			if !ok {
				continue
			}
			y := rowY(g, m)
			color := modeColor[mode]
			text(modeLabelX, y+4, 12, 400, inkSecondary, "end", mode)

			if c.P95 > c.P50 {
				p(`<line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" stroke="%s" stroke-width="2" stroke-linecap="round"/>`,
					xa(c.P50), y, xa(c.P95), y, color)
			}
			p(`<circle cx="%.1f" cy="%.1f" r="4.5" fill="%s" stroke="#ffffff" stroke-width="2"/>`, xa(c.P50), y, color)

			pct := 100 * float64(c.Stale) / float64(max(c.N, 1))
			if c.Stale > 0 {
				xe := xb(pct)
				if xe-bx0 >= 4 {
					// Square at the baseline, 4px rounded corners at the data end.
					p(`<path d="M%.1f %.1f H%.1f Q%.1f %.1f %.1f %.1f V%.1f Q%.1f %.1f %.1f %.1f H%.1f Z" fill="%s"/>`,
						bx0, y-5, xe-4, xe, y-5, xe, y-1, y+1, xe, y+5, xe-4, y+5, bx0, color)
				} else {
					p(`<rect x="%.1f" y="%.1f" width="%.1f" height="10" fill="%s"/>`, bx0, y-5, xe-bx0, color)
				}
				// Round half up (33 of 200 reads is 17%, not Go's half-to-even 16%).
				text(xe+6, y+4, 11.5, 400, inkPrimary, "start", fmt.Sprintf("%.0f%%", math.Floor(pct+0.5)))
			} else if mode == "eventual" {
				text(bx0+6, y+4, 11.5, 400, inkPrimary, "start", "0%")
			}
		}
	}

	// Notes and provenance.
	fy := y1 + 48
	if neverMissed(rep, "strong", "causal") {
		text(left, fy, 12, 400, inkSecondary, "start", fmt.Sprintf(
			"Strong and causal reads never missed: 0 of %d in every region.", rep.Samples))
		fy += 18
	}
	text(left, fy, 12, 400, inkSecondary, "start", fmt.Sprintf(
		"Strong reads go to each shard's leader. Leaders in this run: %s.",
		leaderCounts(rep, regions)))
	prov := fmt.Sprintf("data: docs/read-latency.json (%d samples per row) · gen: %s · %s · %s %s",
		rep.Samples, rep.Command, dateOf(rep.Generated), rep.Go, rep.Platform)
	if rep.Commit != "" {
		prov += " · commit " + rep.Commit
	}
	text(left, fy+22, 11, 400, inkSecondary, "start", prov)

	p(`</svg>`)
	return b.String()
}

// neverMissed reports whether no read at the given modes returned stale data.
func neverMissed(rep *Report, modes ...string) bool {
	for _, c := range rep.Results {
		if slices.Contains(modes, c.Mode) && c.Stale > 0 {
			return false
		}
	}
	return true
}

// leaderCounts summarizes where shard leaders sat, e.g. "us-east 2, us-west 5".
func leaderCounts(rep *Report, regions []string) string {
	count := map[string]int{}
	for _, l := range rep.Leaders {
		if i, j := strings.Index(l, "("), strings.Index(l, ")"); i >= 0 && j > i {
			count[l[i+1:j]]++
		}
	}
	var parts []string
	for _, r := range regions {
		parts = append(parts, fmt.Sprintf("%s %d", r, count[r]))
	}
	return strings.Join(parts, ", ")
}

// describe is the chart's text alternative: every value it plots.
func describe(rep *Report, regions []string, cells map[[2]string]Cell) string {
	var parts []string
	for _, r := range regions {
		var ms []string
		for _, m := range modeOrder {
			c := cells[[2]string{r, m}]
			ms = append(ms, fmt.Sprintf("%s median %.1f ms, p95 %.1f ms, %d of %d missed the write", m, c.P50, c.P95, c.Stale, c.N))
		}
		parts = append(parts, r+": "+strings.Join(ms, "; "))
	}
	return "Read-your-write latency by client region and consistency level. " + strings.Join(parts, ". ") + "."
}

func dateOf(rfc3339 string) string {
	if len(rfc3339) >= 10 {
		return rfc3339[:10]
	}
	return rfc3339
}
