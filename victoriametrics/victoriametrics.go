package victoriametrics

import (
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/rs/zerolog"

	"cscs.ch/hpcdata/elastic"
	"cscs.ch/hpcdata/logging"
	"cscs.ch/hpcdata/util"
)

const wanted_num_timestamps = 5000

type Client struct {
	baseURL string
	token   string
}

type queryResponse struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string        `json:"resultType"`
		Result     []querySeries `json:"result"`
	} `json:"data"`
}

type querySeries struct {
	Metric map[string]string `json:"metric"`
	Values [][]interface{}   `json:"values"`
}

type vmSample struct {
	TS  time.Time
	Val float64
}

type vmSeries struct {
	Metric map[string]string
	Values []vmSample
}

func NewClient(config *util.Config) *Client {
	return &Client{
		baseURL: config.VictoriaMetrics.URL,
		token:   config.VictoriaMetrics.Token,
	}
}

func (c *Client) GetDcgmMetric(metricName string, nodes []util.Node, from time.Time, to time.Time, vcluster string, logger *zerolog.Logger) (*elastic.DcgmMetric, error) {
	if logger == nil {
		logger = logging.Get()
	}

	info, ok := SupportedDCGMMetrics[metricName]
	if !ok {
		return nil, fmt.Errorf("Unsupported DCGM metric: %v", metricName)
	}

	step := getStep(from, to, 10*time.Second) // [TO DO] avoid hard-coding the step duration
	query := buildNodeRegexQuery(info.VMMetric, vcluster, nodes)

	logger.Debug().Msgf("VictoriaMetrics metric=%v query=%v start=%v end=%v step=%v", metricName, query, from.Unix(), to.Unix(), step)

	seriesList, err := c.queryRange(query, from, to, step, logger)
	if err != nil {
		return nil, fmt.Errorf("Failed querying VictoriaMetrics for metric %v: %w", metricName, err)
	}

	stepDuration, err := time.ParseDuration(step)
	if err != nil {
		return nil, fmt.Errorf("Failed parsing step duration %v: %w", step, err)
	}

	ret := elastic.DcgmMetric{MetricByNode: map[string][]elastic.DcgmDataIndexed{}}

	if len(seriesList) == 0 {
		return &ret, nil
	}

	sortSeriesByFirstTimestamp(seriesList)
	ret.Time = responseTimeGrid(seriesList)
	numPoints := len(ret.Time)

	for _, series := range seriesList {
		hostname := series.Metric["hostname"]
		gpuIDStr := series.Metric["gpu_id"]
		gpuID, err := strconv.Atoi(gpuIDStr)
		if err != nil {
			return nil, fmt.Errorf("Failed parsing gpu_id=%v as integer", gpuIDStr)
		}

		// Ensure the per-GPU slot exists and is zero-filled for the whole grid
		for len(ret.MetricByNode[hostname]) <= gpuID {
			ret.MetricByNode[hostname] = append(ret.MetricByNode[hostname], elastic.DcgmDataIndexed{})
			ret.MetricByNode[hostname][len(ret.MetricByNode[hostname])-1].Data = make([]float64, numPoints)
		}
		ret.MetricByNode[hostname][gpuID].GpuIndex = gpuID

		for _, sample := range mapSeriesToGrid(series.Values, ret.Time, stepDuration, logger) {
			ret.MetricByNode[hostname][gpuID].Data[sample.gridIdx] = sample.val
		}
	}

	return &ret, nil
}

type vmstatMetric struct {
	Time         []time.Time
	MetricByNode map[string][]float64
}

func (c *Client) GetVmstatMetric(metricName string, nodes []util.Node, from time.Time, to time.Time, vcluster string, logger *zerolog.Logger) (*vmstatMetric, error) {
	if logger == nil {
		logger = logging.Get()
	}

	info, ok := SupportedVmstatMetrics[metricName]
	if !ok {
		return nil, fmt.Errorf("Unsupported vmstat metric: %v", metricName)
	}

	query := buildNodeRegexQuery(info.VMMetric, vcluster, nodes)
	seriesByNode, err := c.fetchVmstatSeries(map[string]string{metricName: info.VMMetric}, query, from, to, logger)
	if err != nil {
		return nil, err
	}

	ret := vmstatMetric{Time: seriesByNode.Time, MetricByNode: map[string][]float64{}}
	for nid, metrics := range seriesByNode.MetricByNode {
		ret.MetricByNode[nid] = metrics[metricName]
	}
	return &ret, nil
}

type vmstatGroupMetric struct {
	Time         []time.Time
	MetricByNode map[string]map[string][]float64
}

func (c *Client) GetVmstatGroup(group string, nodes []util.Node, from time.Time, to time.Time, vcluster string, logger *zerolog.Logger) (*vmstatGroupMetric, error) {
	if logger == nil {
		logger = logging.Get()
	}

	metricNames, ok := SupportedVmstatGroups[group]
	if !ok {
		return nil, fmt.Errorf("Unsupported vmstat metric group: %v. Supported groups: %v", group, supportedVmstatGroupNames())
	}

	vmMetricByName := make(map[string]string, len(metricNames))
	for _, name := range metricNames {
		vmMetricByName[name] = SupportedVmstatMetrics[name].VMMetric
	}
	query, err := buildVmstatGroupQuery(group, vcluster, nodes)
	if err != nil {
		return nil, err
	}

	return c.fetchVmstatSeries(vmMetricByName, query, from, to, logger)
}

// run a single query_range for one or several vmstat metrics sharing the same
// vcluster/hostname filters, and assembles the returned series on a shared time grid
func (c *Client) fetchVmstatSeries(vmMetricByName map[string]string, query string, from time.Time, to time.Time, logger *zerolog.Logger) (*vmstatGroupMetric, error) {
	vmNameByMetric := make(map[string]string, len(vmMetricByName))
	for shortName, vmMetric := range vmMetricByName {
		vmNameByMetric[vmMetric] = shortName
	}

	step := getStep(from, to, 10*time.Second) // [TO DO] avoid hard-coding the step duration
	logger.Debug().Msgf("VictoriaMetrics vmstat metrics=%v query=%v start=%v end=%v step=%v", vmMetricByName, query, from.Unix(), to.Unix(), step)

	seriesList, err := c.queryRange(query, from, to, step, logger)
	if err != nil {
		return nil, fmt.Errorf("Failed querying VictoriaMetrics for vmstat metrics %v: %w", vmMetricByName, err)
	}

	stepDuration, err := time.ParseDuration(step)
	if err != nil {
		return nil, fmt.Errorf("Failed parsing step duration %v: %w", step, err)
	}

	sortSeriesByFirstTimestamp(seriesList)
	grid := responseTimeGrid(seriesList)
	numPoints := len(grid)

	ret := vmstatGroupMetric{Time: grid, MetricByNode: map[string]map[string][]float64{}}
	for _, series := range seriesList {
		hostname := series.Metric["hostname"]
		shortName, ok := vmNameByMetric[series.Metric["__name__"]]
		if !ok {
			logger.Warn().Msgf("Unexpected metric name %q in vmstat response, skipping series", series.Metric["__name__"])
			continue
		}

		nodeMetrics, ok := ret.MetricByNode[hostname]
		if !ok {
			nodeMetrics = map[string][]float64{}
			for name := range vmMetricByName {
				nodeMetrics[name] = make([]float64, numPoints)
			}
			ret.MetricByNode[hostname] = nodeMetrics
		}

		for _, sample := range mapSeriesToGrid(series.Values, grid, stepDuration, logger) {
			nodeMetrics[shortName][sample.gridIdx] = sample.val
		}
	}

	return &ret, nil
}

func (c *Client) queryRange(query string, from time.Time, to time.Time, step string, logger *zerolog.Logger) ([]vmSeries, error) {
	if logger == nil {
		logger = logging.Get()
	}

	params := url.Values{}
	params.Set("query", query)
	params.Set("start", strconv.FormatInt(from.Unix(), 10))
	params.Set("end", strconv.FormatInt(to.Unix(), 10))
	params.Set("step", step)

	requestURL := fmt.Sprintf("%v/select/0/prometheus/api/v1/query_range?%v", c.baseURL, params.Encode())
	logger.Debug().Msgf("VictoriaMetrics query_range URL=%v", requestURL)

	headers := map[string]string{
		"Authorization": fmt.Sprintf("Bearer %v", c.token),
	}

	resp, err := util.DoRequest("GET", requestURL, headers, nil)
	if err != nil {
		return nil, err
	}
	if err := util.CheckResponse(resp); err != nil {
		return nil, err
	}

	// log the entire response [!! only for debugging !!]
	//logger.Debug().Msgf("VictoriaMetrics query_range response: %v", string(resp.ResponseData))

	var parsed queryResponse
	if err := json.Unmarshal(resp.ResponseData, &parsed); err != nil {
		return nil, fmt.Errorf("Failed unmarshaling VictoriaMetrics response: %w", err)
	}

	if parsed.Status != "success" {
		return nil, fmt.Errorf("VictoriaMetrics query_range returned non-success status %q for query %q", parsed.Status, query)
	}

	if parsed.Data.ResultType != "matrix" {
		return nil, fmt.Errorf("Unexpected result type different from matrix: %q", parsed.Data.ResultType)
	}

	return typedVMResult(parsed.Data.Result, logger), nil
}

// convert raw query response samples to concrete types
func typedVMResult(raw []querySeries, logger *zerolog.Logger) []vmSeries {
	seriesList := make([]vmSeries, 0, len(raw))
	for _, series := range raw {
		values := make([]vmSample, 0, len(series.Values))
		for _, pair := range series.Values {
			if len(pair) != 2 {
				continue
			}
			tsFloat, ok := pair[0].(float64)
			if !ok {
				logger.Warn().Msgf("Failed parsing timestamp %v as float64 from type %T, skipping sample", pair[0], pair[0])
				continue
			}
			valStr, ok := pair[1].(string)
			if !ok {
				logger.Warn().Msgf("Failed parsing value %v as string from type %T, skipping sample", pair[1], pair[1])
				continue
			}
			val, err := strconv.ParseFloat(valStr, 64)
			if err != nil {
				logger.Warn().Msgf("Failed parsing value %v as float64, skipping sample", valStr)
				continue
			}
			values = append(values, vmSample{TS: time.Unix(int64(tsFloat), 0), Val: val})
		}
		seriesList = append(seriesList, vmSeries{Metric: series.Metric, Values: values})
	}
	return seriesList
}

// build a PromQL query that filters by vcluster and by a regex list of hostnames
func buildNodeRegexQuery(metric string, vcluster string, nodes []util.Node) string {
	hostnames := make([]string, 0, len(nodes))
	for _, n := range nodes {
		hostnames = append(hostnames, regexp.QuoteMeta(n.Nid))
	}
	regex := strings.Join(hostnames, "|")
	return fmt.Sprintf(`%v{vcluster="%v", hostname=~"%v"}`, metric, vcluster, regex)
}

// build a PromQL series selector matching all the metrics of a group at once
func buildVmstatGroupQuery(group string, vcluster string, nodes []util.Node) (string, error) {
	metricNames, ok := SupportedVmstatGroups[group]
	if !ok {
		return "", fmt.Errorf("unsupported vmstat metric group: %v. Supported groups: %v", group, supportedVmstatGroupNames())
	}

	alternatives := make([]string, 0, len(metricNames))
	for _, name := range metricNames {
		alternatives = append(alternatives, regexp.QuoteMeta(SupportedVmstatMetrics[name].VMMetric))
	}
	nameRegex := "(" + strings.Join(alternatives, "|") + ")"

	hostnames := make([]string, 0, len(nodes))
	for _, n := range nodes {
		hostnames = append(hostnames, regexp.QuoteMeta(n.Nid))
	}
	hostnameRegex := strings.Join(hostnames, "|")

	return fmt.Sprintf(`{__name__=~%s, vcluster=%s, hostname=~%s}`,
		strconv.Quote(nameRegex),
		strconv.Quote(vcluster),
		strconv.Quote(hostnameRegex),
	), nil
}

func supportedVmstatGroupNames() []string {
	names := make([]string, 0, len(SupportedVmstatGroups))
	for name := range SupportedVmstatGroups {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// This is a rewrite of elastic.go get_interval
// [TO DO]: avoid duplication
func getStep(from, to time.Time, minStep time.Duration) string {
	totalSec := to.Sub(from).Seconds()
	autoStepSec := math.Ceil(totalSec / wanted_num_timestamps)
	if autoStepSec < minStep.Seconds() {
		return fmt.Sprintf("%vs", math.Ceil(minStep.Seconds()))
	}
	return fmt.Sprintf("%vs", autoStepSec)
}

// one raw VictoriaMetrics sample mapped onto the output time grid
type gridSample struct {
	gridIdx int
	val     float64
}

// order series by their first sample's timestamp, for a deterministic grid anchor
func sortSeriesByFirstTimestamp(seriesList []vmSeries) {
	sort.Slice(seriesList, func(i, j int) bool {
		tsI, tsJ := time.Time{}, time.Time{}
		if len(seriesList[i].Values) > 0 {
			tsI = seriesList[i].Values[0].TS
		}
		if len(seriesList[j].Values) > 0 {
			tsJ = seriesList[j].Values[0].TS
		}
		return tsI.Before(tsJ)
	})
}

// shared time grid, taken from the anchor series (most samples, earliest first); nil if all are empty
func responseTimeGrid(seriesList []vmSeries) []time.Time {
	anchor := -1
	for i, series := range seriesList {
		if len(series.Values) == 0 {
			continue
		}
		if anchor == -1 {
			anchor = i
			continue
		}
		if len(series.Values) > len(seriesList[anchor].Values) ||
			(len(series.Values) == len(seriesList[anchor].Values) && series.Values[0].TS.Before(seriesList[anchor].Values[0].TS)) {
			anchor = i
		}
	}
	if anchor == -1 {
		return nil
	}

	values := seriesList[anchor].Values
	grid := make([]time.Time, len(values))
	for i, sample := range values {
		grid[i] = sample.TS
	}
	return grid
}

// assign each raw sample to its nearest grid point, dropping samples further than half a step away
func mapSeriesToGrid(values []vmSample, grid []time.Time, step time.Duration, logger *zerolog.Logger) []gridSample {
	ret := make([]gridSample, 0, len(values))
	if grid == nil {
		return ret
	}

	halfStep := step.Seconds() / 2
	gridIdx := 0
	for _, sample := range values {
		ts := sample.TS

		// advance the grid cursor: samples are sorted by timestamp, so the
		// closest grid point can only move forward
		for gridIdx+1 < len(grid) && absSeconds(grid[gridIdx+1].Sub(ts)) <= absSeconds(grid[gridIdx].Sub(ts)) {
			gridIdx++
		}

		if absSeconds(grid[gridIdx].Sub(ts)) > halfStep {
			logger.Warn().Msgf("Sample at %v dropped: it sits more than half a step (%v) away from the closest grid point %v", ts, step, grid[gridIdx])
			continue
		}
		ret = append(ret, gridSample{gridIdx: gridIdx, val: sample.Val})
	}
	return ret
}

func absSeconds(d time.Duration) float64 {
	return math.Abs(d.Seconds())
}
