package victoriametrics

const dcgmMetricPrefix = "cray_storage.dcgm."
const dcgmMetricValueSuffix = "_value"

var dcgmMetrics = map[string]string{
	"sm_clock":                          "MHz",
	"memory_clock":                      "MHz",
	"memory_temp":                       "°C",
	"gpu_temp":                          "°C",
	"power_usage":                       "W",
	"total_energy_consumption":          "mJ",
	"power_management_limit":            "W",
	"power_management_limit_min":        "W",
	"power_management_limit_max":        "W",
	"power_management_limit_default":    "W",
	"enforced_power_limit":              "W",
	"pcie_tx_throughput":                "KB/s",
	"pcie_rx_throughput":                "KB/s",
	"pcie_replay_counter":               "count",
	"gpu_utilization":                   "%",
	"mem_copy_utilization":              "%",
	"enc_utilization":                   "%",
	"dec_utilization":                   "%",
	"xid_errors":                        "gauge",
	"power_violation":                   "ns",
	"thermal_violation":                 "ns",
	"sync_boost_violation":              "ns",
	"board_limit_violation":             "ns",
	"low_util_violation":                "ns",
	"reliability_violation":             "ns",
	"fb_free":                           "MiB",
	"fb_used":                           "MiB",
	"fb_resv":                           "MiB",
	"ecc_sbe_volatile_total":            "count",
	"ecc_dbe_volatile_total":            "count",
	"ecc_sbe_aggregate_total":           "count",
	"ecc_dbe_aggregate_total":           "count",
	"retired_pages_sbe":                 "count",
	"retired_pages_dbe":                 "count",
	"retired_pages_pending":             "count", // depends on documentation version. might be a boolean gauge
	"uncorrectable_remapped_rows":       "count",
	"correctable_remapped_rows":         "count",
	"row_remap_failure":                 "gauge",
	"nvlink_flit_crc_error_count_total": "count",
	"nvlink_data_crc_error_count_total": "count",
	"nvlink_replay_error_count_total":   "count",
	"nvlink_recovery_error_count_total": "count",
	"nvlink_bandwidth_total":            "MB/s",
	"vgpu_instance_license_status":      "gauge",
	"sm_active":                         "%",
	"sm_occupancy":                      "%",
	"tensor_active":                     "%",
	"dram_active":                       "%",
	"fp64_active":                       "%",
	"fp32_active":                       "%",
	"fp16_active":                       "%",
	"pcie_tx_bytes":                     "B/s",
	"pcie_rx_bytes":                     "B/s",
	"nvlink_tx_bytes":                   "B/s",
	"nvlink_rx_bytes":                   "B/s",
}

const vmstatMetricPrefix = "cray_storage.cray_vmstat."
const vmstatMetricValueSuffix = "_value"

var vmstatMetrics = map[string]string{
	"cpu_id":    "%",
	"cpu_sy":    "%",
	"cpu_us":    "%",
	"cpu_wa":    "%",
	"io_bi":     "blocks/s",
	"io_bo":     "blocks/s",
	"mem_buff":  "KiB",
	"mem_cache": "KiB",
	"mem_free":  "KiB",
	"mem_swpd":  "KiB",
	"procs_b":   "count",
	"procs_r":   "count",
	"swap_si":   "KiB/s",
	"swap_so":   "KiB/s",
	"system_cs": "/s",
	"system_in": "/s",
}

type MetricInfo struct {
	VMMetric string // full Prometheus metric name as stored in VictoriaMetrics
	Unit     string // metric unit
}

// map short metric names to full VictoriaMetrics metric names and units
func buildSupportedMetrics(prefix string, suffix string, metrics map[string]string) map[string]MetricInfo {
	m := make(map[string]MetricInfo, len(metrics))
	for name, unit := range metrics {
		m[name] = MetricInfo{VMMetric: prefix + name + suffix, Unit: unit}
	}
	return m
}

var SupportedDCGMMetrics = buildSupportedMetrics(dcgmMetricPrefix, dcgmMetricValueSuffix, dcgmMetrics)
var SupportedVmstatMetrics = buildSupportedMetrics(vmstatMetricPrefix, vmstatMetricValueSuffix, vmstatMetrics)

var SupportedVmstatGroups = map[string][]string{
	"cpu":    {"cpu_id", "cpu_sy", "cpu_us", "cpu_wa"},
	"mem":    {"mem_buff", "mem_cache", "mem_free", "mem_swpd"},
	"procs":  {"procs_b", "procs_r"},
	"swap":   {"swap_si", "swap_so"},
	"system": {"system_cs", "system_in"},
}

var SupportedChassisEnergyMetric = MetricInfo{VMMetric: "cray_telemetry_energy", Unit: "J"}
var SupportedChassisPowerMetric = MetricInfo{VMMetric: "cray_telemetry_power", Unit: "W"}
