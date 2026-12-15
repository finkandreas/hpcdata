package handler

import (
	"html/template"
	"net/http"

	"cscs.ch/hpcdata/logging"
	"cscs.ch/hpcdata/util"
	"golang.org/x/oauth2"
)

func GetPlotHandler(config *util.Config) func(w http.ResponseWriter, r *http.Request) {
	return wrap(&plotHandler{config})
}

type plotHandler struct {
	config *util.Config
}

func (o *plotHandler) Get(w http.ResponseWriter, r *http.Request) {
	logger := logging.GetReqLogger(r)
	if authorized, claims := is_authorized(r, w, false); authorized {
		logger.Debug().Msgf("authorized with claims=%v", claims)
		// _, _ = w.Write(fmt.Appendf(nil, "authorized with claims=%v\n", claims))
		session := GetSessionStore().GetSession(r, sessionAuth)
		token := session.Values[sessionAuthTokenKey].(oauth2.Token)
		tmpl, err := template.New("response-template").Parse(response)
		pie(logger.Error, err, "Failed parsing template", http.StatusInternalServerError)
		data := plotTmplData{
			JobID:   r.URL.Query().Get("jobid"),
			Cluster: r.URL.Query().Get("cluster"),
			JWT:     token.AccessToken,
		}
		if err := tmpl.Execute(w, data); err != nil {
			logger.Warn().Msgf("Failed rendering template. err=%v", err)
		}
	} else {
		forward_to_auth(w, r, o.config)
	}
}

type plotTmplData struct {
	JobID   string
	Cluster string
	JWT     string
}

var response = `
<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Job stats for jobid={{ .JobID }} on {{ .Cluster }}</title>
  <script src="https://cdn.jsdelivr.net/npm/chart.js@4"></script>
  <script src="https://cdn.jsdelivr.net/npm/chartjs-adapter-date-fns@3/dist/chartjs-adapter-date-fns.bundle.min.js"></script>
  <style>
    html, body {
      margin: 0;
      height: 100%;
    }

    .container {
      display: flex;
      width: 100vw;
      height: 50vh;
    }
    .canvas-wrapper {
      flex: 1;              /* each canvas takes 50% of the row */
      height: 100%;
      display: block;       /* removes the inline-element gap */
      width: 50vh;
    }
  </style>
  <script>
    "use strict";

    /**
     * Entry point: executed once the whole DOM has loaded.
     * Build the entire website inside this function.
     */
    const get_node_metrics = (data) => {
      const metrics = [];
      for (const nodeid of Object.keys(data.nodes)) {
        for (const metricname of Object.keys(data.nodes[nodeid])) {
          if (data.time.length == data.nodes[nodeid][metricname].length && typeof(data.nodes[nodeid][metricname]) == "object") {
            // this is an eligible metric to plot
            metrics.push({data: data.nodes[nodeid][metricname], label: nodeid+"-"+metricname});
          }
        }
      }
      return metrics;
    }
    const get_gpu_metrics = (data) => {
      const metrics = [];
      for (const nodeid of Object.keys(data.nodes)) {
        for (const metricname of Object.keys(data.nodes[nodeid])) {
          if (metricname.indexOf("_unit") > 0 ) continue;
          for (const gpuData of data.nodes[nodeid][metricname]) {
            if (data.time.length == gpuData.data.length && typeof(gpuData.data) == "object") {
              // this is an eligible metric to plot
              metrics.push({data: gpuData.data, label: nodeid+"-"+metricname+"-"+gpuData.gpu_id});
            }
          }
        }
      }
      return metrics;
    }

    const make_chart = (time, metrics, chartId, chartName) => {
      const SEC_TO_MS = 1000;
      const colors = [
        "#e6194b", "#3cb44b", "#4363d8",
        "#f58231", "#911eb4", "#469990"
      ];
      const canvasEl = document.getElementById(chartId);
      canvasEl.previousSibling.remove(); // remove the text "Loading * data..."
      canvasEl.parentNode.textNode = "";
      new Chart(canvasEl, {
        type: "line",
        data: {
          // labels: time, // shared x-axis for all lines
          datasets: metrics.map((value, i) => ({
            label: value.label,
            data: value.data.map((y, j) =>  ({x: time[j]*SEC_TO_MS, y})),
            borderColor: colors[i % colors.length],
            backgroundColor: colors[i % colors.length],
            tension: 0.2, // line smoothness (0 = straight segments)
            pointRadius: 3
          }))
        },
        options: {
          responsive: true,
          maintainAspectRatio: false,
          interaction: { mode: "index", intersect: false }, // hover shows all lines
          scales: {
            x: {
              type: "time",
              time: {
                // unit: "day",   // omit to let Chart.js pick unit automatically
                tooltipFormat: "yyyy-MM-dd HH:mm:ss",        // tooltip format
                displayFormats: {
                  day: "MMM dd",     // axis label, e.g. "Jan 5"
                  hour: "HH:mm",
                  minute: "HH:mm",
                  second: "HH:mm:ss"
                }
              },
              title: { display: true, text: "Time" }
            },
            y: { title: { display: true, text: chartName } }
          }
        }
      });
    }
    async function init() {
      const headers = {
        'Authorization': 'Bearer {{.JWT}}'
      }
      fetch('/metrics/{{.Cluster}}/{{.JobID}}/energy/node', {headers: headers}).then((response) => {
        response.json().then((data) => {
          const metrics = get_node_metrics(data);
          make_chart(data.time, metrics, "chart-energy", "Energy");
        });
      });
      fetch('/metrics/{{.Cluster}}/{{.JobID}}/power/node', {headers: headers}).then((response) => {
        response.json().then((data) => {
          const metrics = get_node_metrics(data);
          make_chart(data.time, metrics, "chart-power", "Power");
        });
      });
      fetch('/metrics/{{.Cluster}}/{{.JobID}}/gpu/gpu_temp', {headers: headers}).then((response) => {
        response.json().then((data) => {
          const metrics = get_gpu_metrics(data);
          make_chart(data.time, metrics, "chart-gpu-temp", "GPU Temperature");
        });
      });
      fetch('/metrics/{{.Cluster}}/{{.JobID}}/node/cpu', {headers: headers}).then((response) => {
        response.json().then((data) => {
          const metrics = get_node_metrics(data);
          make_chart(data.time, metrics, "chart-cpu", "CPU usage");
        });
      });
      fetch('/metrics/{{.Cluster}}/{{.JobID}}/gpu/sm_occupancy', {headers: headers}).then((response) => {
        response.json().then((data) => {
          const metrics = get_gpu_metrics(data);
          make_chart(data.time, metrics, "chart-gpu-occupancy", "GPU SM occupancy");
        });
      });
      fetch('/metrics/{{.Cluster}}/{{.JobID}}/gpu/sm_active', {headers: headers}).then((response) => {
        response.json().then((data) => {
          const metrics = get_gpu_metrics(data);
          make_chart(data.time, metrics, "chart-gpu-active", "GPU SM active");
        });
      });
    }

    document.addEventListener("DOMContentLoaded", init);
  </script>
</head>
<body>
  <div class="container">
    <div class="canvas-wrapper">
      Loading energy data...
      <canvas id="chart-energy"></canvas>
    </div>
    <div class="canvas-wrapper">
      Loading power data...
      <canvas id="chart-power"></canvas>
    </div>
  </div>
  <div class="container">
    <div class="canvas-wrapper">
      Loading GPU temperature data...
      <canvas id="chart-gpu-temp"></canvas>
    </div>
    <div class="canvas-wrapper">
      Loading CPU data...
      <canvas id="chart-cpu"></canvas>
    </div>
  </div>
  <div class="container">
    <div class="canvas-wrapper">
      Loading GPU SM occupancy...
      <canvas id="chart-gpu-occupancy"></canvas>
    </div>
    <div class="canvas-wrapper">
      Loading CPU SM active...
      <canvas id="chart-gpu-active"></canvas>
    </div>
  </div>
</body>
</html>
`
