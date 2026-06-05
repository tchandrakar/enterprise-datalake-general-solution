// TrinoTabs — Recent queries / Connection info for the trino node. The POC API
// doesn't persist a server-side query history, so "Recent queries" surfaces the
// SQL console (Query page) link; "Connection info" reads the node's meta.

import PropTypes from 'prop-types'
import { useNavigate } from 'react-router-dom'

import {
  Box,
  Button,
  EmptyState,
  Icon,
  Stack,
  Typography,
} from '../../../components/ui'

export function TrinoQueriesTab() {
  // react-router-dom is a framework lib (allowed in features) — SPA nav, no reload.
  const navigate = useNavigate()
  return (
    <Stack gap={1.5} sx={{ py: 0.5 }}>
      <EmptyState
        title="No server-side query history"
        detail="This POC does not persist Trino query history. Use the SQL console to run and inspect queries against the lakehouse catalog."
        icon="query"
      />
      <Box sx={{ textAlign: 'center' }}>
        <Button
          variant="outlined"
          startIcon={<Icon name="query" size={16} />}
          onClick={() => navigate('/query')}
        >
          Open SQL console
        </Button>
      </Box>
    </Stack>
  )
}

function Row({ k, v }) {
  return (
    <Stack direction="row" justifyContent="space-between">
      <Typography sx={{ fontSize: 12, color: 'text.secondary' }}>{k}</Typography>
      <Typography
        sx={{ fontSize: 12, fontWeight: 600, fontFamily: 'Roboto Mono, monospace' }}
      >
        {v}
      </Typography>
    </Stack>
  )
}
Row.propTypes = { k: PropTypes.string, v: PropTypes.node }

export function TrinoConnectionTab({ node }) {
  const meta = node?.data?.meta || {}
  return (
    <Stack gap={0.75} sx={{ py: 0.5 }}>
      <Row k="Catalog" v={meta.catalog || 'lakehouse'} />
      <Row k="Version" v={meta.version || '—'} />
      <Row k="Port" v={meta.port ? String(meta.port) : '—'} />
      <Row
        k="JDBC"
        v={`jdbc:trino://localhost:${meta.port || 8085}/${meta.catalog || 'lakehouse'}`}
      />
      <Typography sx={{ fontSize: 11.5, color: 'text.secondary', pt: 0.5 }}>
        Namespaces: bronze · silver · gold. Connect any Trino client to the
        coordinator above to query the Iceberg tables.
      </Typography>
    </Stack>
  )
}
TrinoConnectionTab.propTypes = { node: PropTypes.object }
