package handler

import (
	"encoding/json"
	"net/http"

	"github.com/gorilla/mux"

	"cscs.ch/hpcdata/elastic"
	"cscs.ch/hpcdata/logging"
	"cscs.ch/hpcdata/util"
	"cscs.ch/hpcdata/victoriametrics"
)

type vmChassisEnergy struct {
	config   *util.Config
	esclient *elastic.Client
	vmclient *victoriametrics.Client
}

func GetVMChassisEnergyHandler(config *util.Config, esclient *elastic.Client, vmclient *victoriametrics.Client) func(w http.ResponseWriter, r *http.Request) {
	return wrap(vmChassisEnergy{config, esclient, vmclient})
}

type energyNode struct {
	Energy []float64                      `json:"energy,omitempty"`
	Unit   string                         `json:"unit,omitempty"`
	Series []victoriametrics.SensorSeries `json:"series,omitempty"`
}

func (h vmChassisEnergy) Get(w http.ResponseWriter, r *http.Request) {
	logger := logging.GetReqLogger(r)
	job, from, to := panic_if_no_access(r, h.esclient, h.config)

	vars := mux.Vars(r)
	systemName := vars["system_name"]
	kind, hasKind := vars["kind"]
	if !hasKind {
		kind = "node"
	}

	cluster_config, err := h.config.GetClusterConfig(systemName)
	pie(logger.Warn, err, "", http.StatusBadRequest)

	nodes := resolve_requested_nodes(r, job, logger)

	if !victoriametrics.SensorKindExists(victoriametrics.SensorFamilyEnergy, kind) {
		pie(logger.Warn, herr("Unknown energy kind: "+kind, "kind=`"+kind+"`"), "", http.StatusBadRequest)
	}

	logger.Debug().Msgf("Passed all security checks to fetch VictoriaMetrics energy data kind=%v for job=%+v in the time window from=%v to=%v", kind, job, from, to)

	var sensorData *victoriametrics.SensorData
	if kind == "node" {
		// fallback-aware: anomalous blades get their CPUSubsystem counter merged in
		sensorData, err = h.vmclient.GetEnergyNodeData(nodes, from, to, cluster_config.Name, logger)
	} else {
		sensorData, err = h.vmclient.GetSensorData(victoriametrics.SensorFamilyEnergy, kind, nodes, from, to, cluster_config.Name, logger)
	}
	pie(logger.Error, err, "Failed getting VictoriaMetrics energy data", http.StatusInternalServerError)

	ret := struct {
		Time  []epochTime           `json:"time"`
		Nodes map[string]energyNode `json:"nodes"`
	}{as_epoch_array(sensorData.Time), make(map[string]energyNode, len(nodes))}

	if victoriametrics.SensorKindIsFlat(victoriametrics.SensorFamilyEnergy, kind) {
		for nid, energy := range sensorData.FlatSeries(logger) {
			ret.Nodes[nid] = energyNode{Energy: energy, Unit: sensorData.Unit}
		}
	} else {
		for _, n := range nodes {
			ret.Nodes[n.Nid] = energyNode{Unit: sensorData.Unit, Series: []victoriametrics.SensorSeries{}}
		}
		for nid, series := range sensorData.Nodes {
			ret.Nodes[nid] = energyNode{Unit: sensorData.Unit, Series: series}
		}
	}

	write_bytes, err := json.Marshal(ret)
	_, _ = w.Write(write_bytes)
}
