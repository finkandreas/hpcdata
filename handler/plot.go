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
			Metric:  r.URL.Query().Get("metric"),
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
	Metric  string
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
  <script>
    "use strict";

    // const jwt = '{{ .JWT }}';
    // const cluster = '{{ .Cluster }}'
    // const jobid = '{{ .JobID }}'
    /**
     * Entry point: executed once the whole DOM has loaded.
     * Build the entire website inside this function.
     */
    async function init() {
      const response = await fetch('/metrics/{{.Cluster}}/{{.JobID}}/{{.Metric}}', {
        headers: {
          'Authorization': 'Bearer {{.JWT}}'
        }
      });
      const data = await response.json();
      let metrics = [];
      for (const nodeid of Object.keys(data.nodes)) {
        for (const metricname of Object.keys(data.nodes[nodeid])) {
          if (data.time.length == data.nodes[nodeid][metricname].length and typeof(data.nodes[nodeid][metricname]) == "object") {
            // this is an eligible metric to plot
            metrics.push({data: data.nodes[nodeid][metricname], label: nodeid+"-"+metricname});
          }
        }
      }
      const colors = [
        "#e6194b", "#3cb44b", "#4363d8",
        "#f58231", "#911eb4", "#469990"
      ];
      new Chart(document.getElementById("chart"), {
        type: "line",
        data: {
          labels: data.time, // shared x-axis for all lines
          datasets: metrics.map((value, i) => ({
            label: value.label,
            data: value.data, // one y-value per x label
            borderColor: colors[i % colors.length],
            backgroundColor: colors[i % colors.length],
            tension: 0.2, // line smoothness (0 = straight segments)
            pointRadius: 3
          }))
        },
        options: {
          responsive: true,
          interaction: { mode: "index", intersect: false }, // hover shows all lines
          scales: {
            x: { title: { display: true, text: "Time" } },
            y: { title: { display: true, text: "{{.Metric}}" } }
          }
        }
      });
    }

    document.addEventListener("DOMContentLoaded", init);
  </script>
</head>
<body>
  <canvas id="chart"></canvas>
</body>
</html>
`
