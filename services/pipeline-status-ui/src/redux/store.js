import { configureStore } from '@reduxjs/toolkit'
import { setupListeners } from '@reduxjs/toolkit/query'
import {
  useDispatch as useAppDispatch,
  useSelector as useAppSelector,
} from 'react-redux'

import { notificationMiddleware } from '../lib/notifications/notificationMiddleware'
import { pipelineApi } from './services/pipelineApi'
import notificationsReducer from './slices/notificationsSlice'
import uiReducer from './slices/uiSlice'

const store = configureStore({
  reducer: {
    [pipelineApi.reducerPath]: pipelineApi.reducer,
    ui: uiReducer,
    notifications: notificationsReducer,
  },
  middleware: getDefaultMiddleware =>
    getDefaultMiddleware({
      serializableCheck: false,
      immutableCheck: false,
    }).concat(pipelineApi.middleware, notificationMiddleware),
})

// Required for refetchOnFocus / refetchOnReconnect behaviour.
setupListeners(store.dispatch)

const { dispatch } = store

const useSelector = useAppSelector
const useDispatch = () => useAppDispatch()

export { store, dispatch, useSelector, useDispatch }
