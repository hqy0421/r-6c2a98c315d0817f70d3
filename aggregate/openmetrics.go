package aggregate

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"
)

type ExportOptions struct {
	Prefix         string
	IncludeMembers bool
	IncludeGaps    bool
	Timestamp      time.Time
}

func WriteOpenMetrics(writer io.Writer, result Result, options ExportOptions) error {
	if writer == nil {
		return errors.New("openmetrics writer is required")
	}
	prefix := sanitizeMetric(options.Prefix)
	if prefix == "" {
		prefix = "metricferry"
	}
	timestamp := options.Timestamp
	if timestamp.IsZero() {
		timestamp = result.CalculatedAt
	}
	millis := timestamp.UnixMilli()
	buffer := bufio.NewWriter(writer)
	labels := map[string]string{"kind": string(result.Kind), "uid": result.UID, "status": string(result.Status)}
	metrics := []struct {
		name, help, kind string
		value            float64
	}{
		{"cpu_usage_seconds", "Cumulative CPU time assigned to the workload window.", "counter", float64(result.CPUUsageNanos) / float64(time.Second)},
		{"cpu_average_cores", "Average CPU cores over expected member time.", "gauge", result.AverageCPUCores},
		{"memory_last_bytes", "Sum of last observed member memory.", "gauge", float64(result.MemoryLastBytes)},
		{"memory_peak_bytes", "Sum of member peak memory in the window.", "gauge", float64(result.MemoryPeakBytes)},
		{"oom_events_total", "OOM event increments in accepted intervals.", "counter", float64(result.OOMEvents)},
		{"coverage_ratio", "Reliable covered member time divided by expected member time.", "gauge", result.Coverage},
		{"expected_members", "Members expected in the query window.", "gauge", float64(result.ExpectedMembers)},
		{"observed_members", "Members with at least one interval.", "gauge", float64(result.ObservedMembers)},
		{"max_clock_uncertainty_seconds", "Largest accepted interval clock uncertainty.", "gauge", result.MaxUncertainty.Seconds()},
	}
	for _, metric := range metrics {
		name := prefix + "_" + metric.name
		fmt.Fprintf(buffer, "# HELP %s %s\n", name, metric.help)
		fmt.Fprintf(buffer, "# TYPE %s %s\n", name, metric.kind)
		fmt.Fprintf(buffer, "%s%s %s %d\n", name, formatLabels(labels), strconv.FormatFloat(metric.value, 'g', -1, 64), millis)
	}
	if options.IncludeMembers {
		for _, member := range result.Members {
			memberLabels := map[string]string{"kind": string(result.Kind), "uid": result.UID, "instance": member.Instance.String(), "container": member.ContainerName}
			fmt.Fprintf(buffer, "%s_member_coverage_ratio%s %s %d\n", prefix, formatLabels(memberLabels), strconv.FormatFloat(member.Coverage, 'g', -1, 64), millis)
			fmt.Fprintf(buffer, "%s_member_cpu_usage_seconds%s %s %d\n", prefix, formatLabels(memberLabels), strconv.FormatFloat(float64(member.CPUUsageNanos)/float64(time.Second), 'g', -1, 64), millis)
			fmt.Fprintf(buffer, "%s_member_memory_last_bytes%s %d %d\n", prefix, formatLabels(memberLabels), member.MemoryLastBytes, millis)
			if options.IncludeGaps {
				fmt.Fprintf(buffer, "%s_member_gap_count%s %d %d\n", prefix, formatLabels(memberLabels), len(member.Gaps), millis)
			}
		}
	}
	for _, reason := range result.Reasons {
		reasonLabels := map[string]string{"kind": string(result.Kind), "uid": result.UID, "reason": reason}
		fmt.Fprintf(buffer, "%s_result_reason%s 1 %d\n", prefix, formatLabels(reasonLabels), millis)
	}
	fmt.Fprintln(buffer, "# EOF")
	return buffer.Flush()
}

func sanitizeMetric(value string) string {
	value = strings.TrimSpace(value)
	var builder strings.Builder
	for index, r := range value {
		valid := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r == '_' || (index > 0 && r >= '0' && r <= '9')
		if valid {
			builder.WriteRune(r)
		} else {
			builder.WriteByte('_')
		}
	}
	return strings.Trim(builder.String(), "_")
}
func formatLabels(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	keys := make([]string, 0, len(labels))
	for key := range labels {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var builder strings.Builder
	builder.WriteByte('{')
	for i, key := range keys {
		if i > 0 {
			builder.WriteByte(',')
		}
		builder.WriteString(sanitizeMetric(key))
		builder.WriteString("=\"")
		builder.WriteString(escapeLabel(labels[key]))
		builder.WriteByte('"')
	}
	builder.WriteByte('}')
	return builder.String()
}
func escapeLabel(value string) string {
	value = strings.ReplaceAll(value, "\\", "\\\\")
	value = strings.ReplaceAll(value, "\n", "\\n")
	value = strings.ReplaceAll(value, "\"", "\\\"")
	return value
}

type ParsedMetric struct {
	Name      string
	Labels    map[string]string
	Value     float64
	Timestamp int64
}

func ParseMetricLine(line string) (ParsedMetric, error) {
	line = strings.TrimSpace(line)
	if line == "" || strings.HasPrefix(line, "#") {
		return ParsedMetric{}, errors.New("line is not a metric sample")
	}
	fields := strings.Fields(line)
	if len(fields) < 2 || len(fields) > 3 {
		return ParsedMetric{}, errors.New("metric line must contain value and optional timestamp")
	}
	namePart := fields[0]
	parsed := ParsedMetric{Labels: make(map[string]string)}
	if brace := strings.IndexByte(namePart, '{'); brace >= 0 {
		if !strings.HasSuffix(namePart, "}") {
			return parsed, errors.New("metric labels are not closed")
		}
		parsed.Name = namePart[:brace]
		body := strings.TrimSuffix(namePart[brace+1:], "}")
		for _, pair := range splitLabels(body) {
			parts := strings.SplitN(pair, "=", 2)
			if len(parts) != 2 {
				return parsed, errors.New("invalid metric label")
			}
			value, err := strconv.Unquote(parts[1])
			if err != nil {
				return parsed, err
			}
			parsed.Labels[parts[0]] = value
		}
	} else {
		parsed.Name = namePart
	}
	value, err := strconv.ParseFloat(fields[1], 64)
	if err != nil {
		return parsed, err
	}
	parsed.Value = value
	if len(fields) == 3 {
		parsed.Timestamp, err = strconv.ParseInt(fields[2], 10, 64)
	}
	return parsed, err
}
func splitLabels(value string) []string {
	var result []string
	start := 0
	quoted := false
	escaped := false
	for i, r := range value {
		switch {
		case escaped:
			escaped = false
		case r == '\\':
			escaped = true
		case r == '"':
			quoted = !quoted
		case r == ',' && !quoted:
			result = append(result, value[start:i])
			start = i + 1
		}
	}
	if start < len(value) {
		result = append(result, value[start:])
	}
	return result
}
