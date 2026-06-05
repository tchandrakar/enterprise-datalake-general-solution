// DESIGN LAYER — 60s rolling sparkline. See ./README.md.
//
// This is the ONLY module that imports highcharts. The Highcharts spec is
// deliberately minimal (no axes/grid/legend); a single areaspline colored by
// status semantic. `data` is an array of numbers (or [x,y] pairs).

import Highcharts from 'highcharts'
import HighchartsReact from 'highcharts-react-official'
import PropTypes from 'prop-types'
import { useMemo } from 'react'

export default function MetricSparkline({
  data = [],
  color = '#2A6AF1',
  height = 36,
  width = 120,
}) {
  const options = useMemo(
    () => ({
      chart: {
        type: 'areaspline',
        backgroundColor: 'transparent',
        margin: [2, 2, 2, 2],
        spacing: [0, 0, 0, 0],
        height,
        width,
        animation: false,
      },
      title: { text: null },
      credits: { enabled: false },
      legend: { enabled: false },
      tooltip: {
        enabled: true,
        useHTML: false,
        backgroundColor: '#1A1A1A',
        style: { color: '#FFFFFF', fontSize: '11px' },
        formatter() {
          return `<b>${Highcharts.numberFormat(this.y, 0)}</b>`
        },
      },
      xAxis: { visible: false, startOnTick: false, endOnTick: false },
      yAxis: { visible: false, startOnTick: false, endOnTick: false, min: 0 },
      plotOptions: {
        areaspline: {
          fillOpacity: 0.18,
          lineWidth: 1.5,
          marker: {
            enabled: false,
            states: { hover: { enabled: true, radius: 3 } },
          },
          states: { hover: { lineWidth: 2 } },
          animation: false,
        },
      },
      series: [
        {
          name: 'metric',
          color,
          data: Array.isArray(data) ? data : [],
        },
      ],
    }),
    [data, color, height, width]
  )

  return <HighchartsReact highcharts={Highcharts} options={options} />
}

MetricSparkline.propTypes = {
  data: PropTypes.arrayOf(
    PropTypes.oneOfType([PropTypes.number, PropTypes.arrayOf(PropTypes.number)])
  ),
  color: PropTypes.string,
  height: PropTypes.number,
  width: PropTypes.number,
}
