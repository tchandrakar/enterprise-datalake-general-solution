import { createSlice } from '@reduxjs/toolkit'

const initial = {
  // Pipeline page — drilldown drawer
  drilldown: { open: false, nodeId: null },
  // Topology view: collapse upstream/downstream details
  topologyCompact: false,
}

const uiSlice = createSlice({
  name: 'ui',
  initialState: initial,
  reducers: {
    openDrilldown(state, action) {
      state.drilldown.open = true
      state.drilldown.nodeId = action.payload
    },
    closeDrilldown(state) {
      state.drilldown.open = false
      state.drilldown.nodeId = null
    },
    toggleTopologyCompact(state) {
      state.topologyCompact = !state.topologyCompact
    },
  },
})

export const { openDrilldown, closeDrilldown, toggleTopologyCompact } =
  uiSlice.actions
export default uiSlice.reducer
