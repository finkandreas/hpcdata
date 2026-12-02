package victoriametrics

import (
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"regexp"
	"slices"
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

	resp, err := c.queryRange(query, from, to, step, logger)
	if err != nil {
		return nil, fmt.Errorf("Failed querying VictoriaMetrics for metric %v: %w", metricName, err)
	}

	stepDuration, err := time.ParseDuration(step)
	if err != nil {
		return nil, fmt.Errorf("Failed parsing step duration %v: %w", step, err)
	}

	ret := elastic.DcgmMetric{MetricByNode: map[string][]elastic.DcgmDataIndexed{}}

	if len(resp.Data.Result) == 0 {
		return &ret, nil
	}

	// Build a time grid aligned to the requested step
	numPoints := int(to.Sub(from).Seconds()/stepDuration.Seconds()) + 1
	ret.Time = make([]time.Time, numPoints)
	for i := range numPoints {
		ret.Time[i] = from.Add(time.Duration(i) * stepDuration)
	}

	for _, series := range resp.Data.Result {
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
			ts := time.Unix(int64(tsFloat), 0)
			idx := int(ts.Sub(from).Seconds() / stepDuration.Seconds())
			if idx >= 0 && idx < numPoints {
				ret.MetricByNode[hostname][gpuID].Data[idx] = val
			} else {
				logger.Warn().Msgf("Time index %v falling out of bounds [%v, %v)", idx, 0, numPoints)
			}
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
	seriesByNode, err := c.fetchVmstatSeries(map[string]string{metricName: info.VMMetric}, query, from, to, vcluster, logger)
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

	return c.fetchVmstatSeries(vmMetricByName, query, from, to, vcluster, logger)
}

// run a single query_range for one or several vmstat metrics sharing the same
// vcluster/hostname filters, and assembles the returned series on a shared time grid
func (c *Client) fetchVmstatSeries(vmMetricByName map[string]string, query string, from time.Time, to time.Time, vcluster string, logger *zerolog.Logger) (*vmstatGroupMetric, error) {
	vmNameByMetric := make(map[string]string, len(vmMetricByName))
	for shortName, vmMetric := range vmMetricByName {
		vmNameByMetric[vmMetric] = shortName
	}

	step := getStep(from, to, 10*time.Second) // [TO DO] avoid hard-coding the step duration
	logger.Debug().Msgf("VictoriaMetrics vmstat metrics=%v query=%v start=%v end=%v step=%v", vmMetricByName, query, from.Unix(), to.Unix(), step)

	resp, err := c.queryRange(query, from, to, step, logger)
	if err != nil {
		return nil, fmt.Errorf("Failed querying VictoriaMetrics for vmstat metrics %v: %w", vmMetricByName, err)
	}

	stepDuration, err := time.ParseDuration(step)
	if err != nil {
		return nil, fmt.Errorf("Failed parsing step duration %v: %w", step, err)
	}

	numPoints := int(to.Sub(from).Seconds()/stepDuration.Seconds()) + 1
	ret := vmstatGroupMetric{Time: make([]time.Time, numPoints), MetricByNode: map[string]map[string][]float64{}}
	for i := range numPoints {
		ret.Time[i] = from.Add(time.Duration(i) * stepDuration)
	}

	for _, series := range resp.Data.Result {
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
			ts := time.Unix(int64(tsFloat), 0)
			idx := int(ts.Sub(from).Seconds() / stepDuration.Seconds())
			if idx >= 0 && idx < numPoints {
				nodeMetrics[shortName][idx] = val
			} else {
				logger.Warn().Msgf("Time index %v falling out of bounds [%v, %v)", idx, 0, numPoints)
			}
		}
	}

	return &ret, nil
}

func (c *Client) queryRange(query string, from time.Time, to time.Time, step string, logger *zerolog.Logger) (*queryResponse, error) {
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

	return &parsed, nil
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
