package main

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// Sample is one metric sample from an exposition-format scrape. Labels are kept
// because refusal reasons and model names live in them.
type Sample struct {
	Name   string
	Labels map[string]string
	Value  float64
}

// Label returns a label value, or "" when the label is absent.
func (s Sample) Label(k string) string { return s.Labels[k] }

// ParseMetrics reads the Prometheus text exposition format.
//
// It is deliberately forgiving: unknown lines, malformed values and truncated
// scrapes are skipped rather than fatal, because a metrics endpoint is an
// annotation source and must never be able to take the request path down.
func ParseMetrics(r io.Reader, maxBytes int64) ([]Sample, error) {
	if maxBytes <= 0 {
		maxBytes = 16 << 20
	}
	sc := bufio.NewScanner(io.LimitReader(r, maxBytes))
	sc.Buffer(make([]byte, 0, 64*1024), 2<<20)

	out := make([]Sample, 0, 1024)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || line[0] == '#' {
			continue
		}
		if s, ok := parseLine(line); ok {
			out = append(out, s)
		}
	}
	return out, sc.Err()
}

func parseLine(line string) (Sample, bool) {
	// Split name/labels from value: the value is the last field. Exposition
	// allows an optional trailing millisecond timestamp, so accept 2 or 3 fields.
	fields := strings.Fields(line)
	if len(fields) < 2 {
		return Sample{}, false
	}
	sample := Sample{Labels: map[string]string{}}

	nameAndLabels := fields[0]
	if i := strings.IndexByte(nameAndLabels, '{'); i >= 0 {
		sample.Name = nameAndLabels[:i]
		labels, ok := parseLabels(nameAndLabels[i:])
		if !ok {
			return Sample{}, false
		}
		sample.Labels = labels
	} else {
		sample.Name = nameAndLabels
	}
	if sample.Name == "" {
		return Sample{}, false
	}

	v, err := strconv.ParseFloat(fields[1], 64)
	if err != nil {
		return Sample{}, false
	}
	sample.Value = v
	return sample, true
}

// parseLabels parses `{k="v",k2="v2"}`. A trailing timestamp is never part of
// this string, so a missing final brace is treated as malformed.
func parseLabels(s string) (map[string]string, bool) {
	if len(s) < 2 || s[0] != '{' {
		return nil, false
	}
	end := strings.LastIndexByte(s, '}')
	if end < 0 {
		return nil, false
	}
	body := s[1:end]
	labels := map[string]string{}

	i := 0
	for i < len(body) {
		start := i
		for i < len(body) && body[i] != '=' {
			i++
		}
		key := strings.TrimSpace(body[start:i])
		if i >= len(body) {
			break
		}
		i++ // consume '='

		var val strings.Builder
		if i < len(body) && body[i] == '"' {
			i++ // opening quote
			for i < len(body) {
				c := body[i]
				if c == '\\' && i+1 < len(body) {
					i++
					switch body[i] {
					case 'n':
						val.WriteByte('\n')
					case 't':
						val.WriteByte('	')
					default:
						val.WriteByte(body[i])
					}
					i++
					continue
				}
				if c == '"' {
					i++
					break
				}
				val.WriteByte(c)
				i++
			}
		} else {
			// Unquoted values are not legal exposition, but tolerate them
			// rather than dropping the whole line.
			start2 := i
			for i < len(body) && body[i] != ',' {
				i++
			}
			val.WriteString(strings.TrimSpace(body[start2:i]))
		}

		if key != "" {
			labels[key] = val.String()
		}
		for i < len(body) && (body[i] == ',' || body[i] == ' ') {
			i++
		}
	}
	return labels, true
}

// Series finds the first sample matching name and every required label.
func Series(samples []Sample, name string, required map[string]string) (Sample, bool) {
	for _, s := range samples {
		if s.Name != name {
			continue
		}
		ok := true
		for k, v := range required {
			if s.Label(k) != v {
				ok = false
				break
			}
		}
		if ok {
			return s, true
		}
	}
	return Sample{}, false
}

// SumByLabel sums every sample with the given name whose labels carry `label`,
// keyed by that label's value. Used for per-reason refusal counters.
func SumByLabel(samples []Sample, name, label string) map[string]float64 {
	out := map[string]float64{}
	for _, s := range samples {
		if s.Name != name {
			continue
		}
		v, ok := s.Labels[label]
		if !ok {
			continue
		}
		out[v] += s.Value
	}
	return out
}

func firstValue(samples []Sample, names ...string) (float64, bool) {
	for _, n := range names {
		for _, s := range samples {
			if s.Name == n && len(s.Labels) == 0 {
				return s.Value, true
			}
		}
	}
	for _, n := range names {
		for _, s := range samples {
			if s.Name == n {
				return s.Value, true
			}
		}
	}
	return 0, false
}

func describe(s Sample) string {
	if len(s.Labels) == 0 {
		return s.Name
	}
	parts := make([]string, 0, len(s.Labels))
	for k, v := range s.Labels {
		parts = append(parts, fmt.Sprintf("%s=%q", k, v))
	}
	return s.Name + "{" + strings.Join(parts, ",") + "}"
}
