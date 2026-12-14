package handler

import (
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/gorilla/mux"

	"cscs.ch/hpcdata/elastic"
	"cscs.ch/hpcdata/logging"
	"cscs.ch/hpcdata/util"
	"cscs.ch/hpcdata/victoriametrics"
)

type vmChassisPower struct {
	config   *util.Config
	esclient *elastic.Client
	vmclient *victoriametrics.Client
}

func GetVMChassisPowerHandler(config *util.Config, esclient *elastic.Client, vmclient *victoriametrics.Client) func(w http.ResponseWriter, r *http.Request) {
	return wrap(vmChassisPower{config, esclient, vmclient})
}

type powerNode struct {
	Power  []float64                      `json:"power,omitempty"`
	Unit   string                         `json:"unit,omitempty"`
	Series []victoriametrics.SensorSeries `json:"series,omitempty"`
}

func (h vmChassisPower) Get(w http.ResponseWriter, r *http.Request) {
	logger := logging.GetReqLogger(r)
	job, from, to := panic_if_no_access(r, h.esclient, h.config)

	vars := mux.Vars(r)
	systemName := vars["system_name"]
	kind, hasKind := vars["kind"]

	cluster_config, err := h.config.GetClusterConfig(systemName)
	pie(logger.Warn, err, "", http.StatusBadRequest)

	nodes := resolve_requested_nodes(r, job, logger)

	ret := struct {
		Time  []epochTime          `json:"time"`
		Nodes map[string]powerNode `json:"nodes"`
	}{nil, make(map[string]powerNode, len(nodes))}

	if hasKind {
		logger.Debug().Msgf("Passed all security checks to fetch VictoriaMetrics power sensor data kind=%v for job=%+v in the time window from=%v to=%v", kind, job, from, to)

		sensorData, err := h.vmclient.GetSensorData(victoriametrics.SensorFamilyPower, kind, nodes, from, to, cluster_config.Name, logger)
		if err != nil {
			// unknown kind or other bad request
			pie(logger.Warn, herr("Unknown power kind: "+kind, fmt.Sprintf("kind=`%v` err=%v", kind, err)), "", http.StatusBadRequest)
		}

		ret.Time = as_epoch_array(sensorData.Time)
		for _, n := range nodes {
			ret.Nodes[n.Nid] = powerNode{Unit: sensorData.Unit, Series: []victoriametrics.SensorSeries{}}
		}
		for nid, series := range sensorData.Nodes {
			ret.Nodes[nid] = powerNode{Unit: sensorData.Unit, Series: series}
		}
	} else {
		logger.Debug().Msgf("Passed all security checks to fetch VictoriaMetrics chassis power data for job=%+v in the time window from=%v to=%v", job, from, to)

		chassisPower, err := h.vmclient.GetNodePower(nodes, from, to, cluster_config.Name, logger)
		pie(logger.Error, err, "Failed getting VictoriaMetrics chassis power", http.StatusInternalServerError)

		ret.Time = as_epoch_array(chassisPower.Time)
		for nid, power := range chassisPower.PowerByNode {
			ret.Nodes[nid] = powerNode{Power: power, Unit: "W"}
		}
	}

	write_bytes, err := json.Marshal(ret)
	_, _ = w.Write(write_bytes)
}
