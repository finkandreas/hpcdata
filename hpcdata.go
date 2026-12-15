package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/gorilla/mux"
	"github.com/rs/zerolog"

	"cscs.ch/hpcdata/elastic"
	"cscs.ch/hpcdata/handler"
	"cscs.ch/hpcdata/logging"
	"cscs.ch/hpcdata/util"
	"cscs.ch/hpcdata/victoriametrics"
)

type LimitBodyMiddleware struct {
	limit int64
}

func (lmb *LimitBodyMiddleware) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, lmb.limit)
		next.ServeHTTP(w, r)
	})
}

func main() {
	logging.SetLogLevels(zerolog.WarnLevel, zerolog.DebugLevel, zerolog.InfoLevel)
	logger := logging.Get()

	var configpath string
	flag.StringVar(&configpath, "config", "config.yaml", "Path to config YAML file")
	flag.Parse()
	config := util.ReadConfig(configpath)

	db := util.NewDb(config.GetDBPath())

	esclient := elastic.NewClient(config)

	vmclient := victoriametrics.NewClient(config)

	handler.Init(config)
	for _, jwt_signing_url := range config.OpenID.OauthSigners {
		handler.PrepareJwksKeyfunc(jwt_signing_url)
	}

	reqHandler := mux.NewRouter()
	reqHandler.HandleFunc("/metrics/{system_name}/{job_id}/capstor/global", handler.GetCapstorGlobalHandler(config, esclient))

	// [deprecated] GPU temperature from Elastic
	reqHandler.HandleFunc("/deprecated/metrics/{system_name}/{job_id}/gpu/temperature", handler.GetGpuTemperatureHandler(config, esclient))
	reqHandler.HandleFunc("/deprecated/metrics/{system_name}/{job_id}/{node_id}/gpu/temperature", handler.GetGpuTemperatureHandler(config, esclient))

	// VictoriaMetrics DCGM metrics
	reqHandler.HandleFunc("/metrics/{system_name}/{job_id}/gpu/{metric_name}", handler.GetVMDcgmHandler(config, esclient, vmclient))
	reqHandler.HandleFunc("/metrics/{system_name}/{job_id}/{node_id}/gpu/{metric_name}", handler.GetVMDcgmHandler(config, esclient, vmclient))

	// Energy/power telemetry from Elastic
	reqHandler.HandleFunc("/metrics/{system_name}/{job_id}/node/energy", handler.GetChassisEnergyHandler(config, esclient))
	reqHandler.HandleFunc("/metrics/{system_name}/{job_id}/{node_id}/node/energy", handler.GetChassisEnergyHandler(config, esclient))
	reqHandler.HandleFunc("/metrics/{system_name}/{job_id}/node/power", handler.GetChassisPowerHandler(config, esclient))
	reqHandler.HandleFunc("/metrics/{system_name}/{job_id}/{node_id}/node/power", handler.GetChassisPowerHandler(config, esclient))

	// VictoriaMetrics node vmstat groups: {cpu, mem, procs, swap, system}
	reqHandler.HandleFunc("/metrics/{system_name}/{job_id}/node/{group}", handler.GetVMVmstatGroupHandler(config, esclient, vmclient))
	reqHandler.HandleFunc("/metrics/{system_name}/{job_id}/{node_id}/node/{group}", handler.GetVMVmstatGroupHandler(config, esclient, vmclient))

	// VictoriaMetrics per-sensor energy / power
	reqHandler.HandleFunc("/metrics/{system_name}/{job_id}/energy/{kind}", handler.GetVMChassisEnergyHandler(config, esclient, vmclient))
	reqHandler.HandleFunc("/metrics/{system_name}/{job_id}/{node_id}/energy/{kind}", handler.GetVMChassisEnergyHandler(config, esclient, vmclient))
	reqHandler.HandleFunc("/metrics/{system_name}/{job_id}/power/{kind}", handler.GetVMChassisPowerHandler(config, esclient, vmclient))
	reqHandler.HandleFunc("/metrics/{system_name}/{job_id}/{node_id}/power/{kind}", handler.GetVMChassisPowerHandler(config, esclient, vmclient))

	// [deprecated] global node data from Elastic
	reqHandler.HandleFunc("/deprecated/metrics/{system_name}/{job_id}/node/memory", handler.GetNodeMemoryHandler(config, esclient))
	reqHandler.HandleFunc("/deprecated/metrics/{system_name}/{job_id}/{node_id}/node/memory", handler.GetNodeMemoryHandler(config, esclient))
	reqHandler.HandleFunc("/deprecated/metrics/{system_name}/{job_id}/node/cpu", handler.GetNodeCpuHandler(config, esclient))
	reqHandler.HandleFunc("/deprecated/metrics/{system_name}/{job_id}/{node_id}/node/cpu", handler.GetNodeCpuHandler(config, esclient))

	// [deprecated] Energy/power telemetry from Elastic
	reqHandler.HandleFunc("/deprecated/metrics/{system_name}/{job_id}/node/energy", handler.GetChassisEnergyHandler(config, esclient))
	reqHandler.HandleFunc("/deprecated/metrics/{system_name}/{job_id}/{node_id}/node/energy", handler.GetChassisEnergyHandler(config, esclient))
	reqHandler.HandleFunc("/deprecated/metrics/{system_name}/{job_id}/node/power", handler.GetChassisPowerHandler(config, esclient))
	reqHandler.HandleFunc("/deprecated/metrics/{system_name}/{job_id}/{node_id}/node/power", handler.GetChassisPowerHandler(config, esclient))

	reqHandler.HandleFunc("/metrics/{system_name}/{job_id}/custom", handler.GetCustomMetricHandler(config, esclient, &db))
	reqHandler.HandleFunc("/metrics/{system_name}/{job_id}/{node_id}/custom", handler.GetCustomMetricHandler(config, esclient, &db))

	reqHandler.HandleFunc("/logs/{system_name}/{job_id}/syslog", handler.GetSyslogHandler(config, esclient))
	reqHandler.HandleFunc("/logs/{system_name}/{job_id}/{node_id}/syslog", handler.GetSyslogHandler(config, esclient))

	reqHandler.HandleFunc("/oauth2/auth", handler.GetOidcLoginHandler(config))
	reqHandler.HandleFunc("/oauth2/callback", handler.GetOidcLoginHandler(config))

	reqHandler.HandleFunc("/ui/plot", handler.GetPlotHandler(config))

	// This is just some debugging handler, do not add it in real deployments
	//reqHandler.HandleFunc("/test", handler.GetTestHandler())

	reqHandler.PathPrefix("/").Handler(handler.CatchAllHandler{})

	// install middlewares that
	// - Restrict maximum body length to some reasonable size (1MB), we do NOT expect larger requests, thus it should be an error
	// - Log every request, with all headers and full body. This way we can reproduce every request
	loggingMiddleware := logging.RequestLoggingMiddleware{Logger: logger}
	limitBodyMiddleware := LimitBodyMiddleware{config.Server.MaxBodySize}
	reqHandler.Use(limitBodyMiddleware.Middleware)
	reqHandler.Use(loggingMiddleware.Middleware)

	listenAddress := fmt.Sprintf("%v:%v", config.Server.Address, config.Server.Port)
	server := &http.Server{
		Addr:              listenAddress,
		ReadHeaderTimeout: 1 * time.Second,
		Handler:           reqHandler,
	}
	log.Printf("Starting server on %v", listenAddress)
	log.Fatalf("Server stopped. err=%v", server.ListenAndServe())
}
