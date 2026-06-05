// SQL-console suggestions panel — presentational shell around buildSuggestions.
//
// Design imports come ONLY from src/components/ui (no @mui/* here), matching the
// design-adapter contract. The panel renders the grouped suggestions: each table
// is a collapsible section of clickable rows. Clicking a row INSERTS its SQL into
// the editor (onInsert); the inline play button RUNS it (onRun). The parent owns
// both the catalog fetch and the editor state, so this component stays dumb.

import { useState } from 'react'
import PropTypes from 'prop-types'

import {
  Box,
  Card,
  Chip,
  Collapse,
  Divider,
  EmptyState,
  Icon,
  IconButton,
  LoadingState,
  Stack,
  Tooltip,
  Typography,
} from '../../components/ui'

const KIND_ICON = {
  table: 'table',
  joins: 'trino',
}

function SuggestionRow({ item, onInsert, onRun }) {
  return (
    <Stack
      direction="row"
      alignItems="center"
      gap={0.5}
      sx={{
        px: 1,
        py: 0.5,
        borderRadius: 1,
        '&:hover': { bgcolor: 'action.hover' },
      }}
    >
      <Tooltip title={item.sql} placement="right">
        <Box
          component="button"
          type="button"
          onClick={() => onInsert(item.sql)}
          sx={{
            flex: 1,
            minWidth: 0,
            textAlign: 'left',
            border: 0,
            bgcolor: 'transparent',
            cursor: 'pointer',
            p: 0,
            color: 'inherit',
          }}
        >
          <Typography sx={{ fontSize: 12.5, fontWeight: 600, lineHeight: 1.3 }}>
            {item.label}
          </Typography>
          {item.description ? (
            <Typography
              sx={{
                fontSize: 11,
                color: 'text.secondary',
                whiteSpace: 'nowrap',
                overflow: 'hidden',
                textOverflow: 'ellipsis',
              }}
            >
              {item.description}
            </Typography>
          ) : null}
        </Box>
      </Tooltip>
      <Tooltip title="Run this query">
        <IconButton
          size="small"
          onClick={() => onRun(item.sql)}
          aria-label={`Run: ${item.label}`}
        >
          <Icon name="start" size={16} />
        </IconButton>
      </Tooltip>
    </Stack>
  )
}
SuggestionRow.propTypes = {
  item: PropTypes.shape({
    label: PropTypes.string.isRequired,
    description: PropTypes.string,
    sql: PropTypes.string.isRequired,
  }).isRequired,
  onInsert: PropTypes.func.isRequired,
  onRun: PropTypes.func.isRequired,
}

function SuggestionGroup({ group, defaultOpen, onInsert, onRun }) {
  const [open, setOpen] = useState(defaultOpen)
  return (
    <Box>
      <Stack
        direction="row"
        alignItems="center"
        gap={0.75}
        onClick={() => setOpen(o => !o)}
        sx={{ px: 1, py: 0.75, cursor: 'pointer', userSelect: 'none' }}
      >
        <Icon
          name={open ? 'menuOpen' : 'menu'}
          size={14}
          color="text.secondary"
        />
        <Icon
          name={KIND_ICON[group.kind] || 'table'}
          size={16}
          color="text.secondary"
        />
        <Typography
          sx={{
            flex: 1,
            fontSize: 12.5,
            fontWeight: 700,
            fontFamily: 'Roboto Mono, monospace',
            whiteSpace: 'nowrap',
            overflow: 'hidden',
            textOverflow: 'ellipsis',
          }}
        >
          {group.title}
        </Typography>
        <Chip label={group.items.length} size="small" />
      </Stack>
      <Collapse in={open} unmountOnExit>
        <Stack gap={0.25} sx={{ pb: 0.5 }}>
          {group.items.map(item => (
            <SuggestionRow
              key={item.id}
              item={item}
              onInsert={onInsert}
              onRun={onRun}
            />
          ))}
        </Stack>
      </Collapse>
      <Divider />
    </Box>
  )
}
SuggestionGroup.propTypes = {
  group: PropTypes.shape({
    title: PropTypes.string.isRequired,
    kind: PropTypes.string,
    items: PropTypes.array.isRequired,
  }).isRequired,
  defaultOpen: PropTypes.bool.isRequired,
  onInsert: PropTypes.func.isRequired,
  onRun: PropTypes.func.isRequired,
}

/**
 * SuggestionsPanel — renders grouped Trino suggestions for the SQL console.
 *
 * Props:
 *   groups   — output of buildSuggestions(tables) (grouped by table + "Joins").
 *   loading  — catalog still fetching (shows skeletons).
 *   onInsert — (sql) => void; called when a row is clicked (insert into editor).
 *   onRun    — (sql) => void; called by a row's play button (insert + execute).
 */
export default function SuggestionsPanel({ groups, loading, onInsert, onRun }) {
  return (
    <Card sx={{ height: '100%', display: 'flex', flexDirection: 'column' }}>
      <Stack
        direction="row"
        alignItems="center"
        gap={0.75}
        sx={{ px: 1.5, py: 1 }}
      >
        <Icon name="query" size={16} color="text.secondary" />
        <Typography sx={{ fontSize: 13, fontWeight: 700 }}>
          Suggestions
        </Typography>
      </Stack>
      <Divider />
      <Box sx={{ flex: 1, overflowY: 'auto' }}>
        {loading && !groups.length ? (
          <LoadingState rows={6} height={28} />
        ) : groups.length ? (
          groups.map((group, i) => (
            <SuggestionGroup
              key={group.key}
              group={group}
              defaultOpen={i === 0}
              onInsert={onInsert}
              onRun={onRun}
            />
          ))
        ) : (
          <EmptyState
            icon="tables"
            title="No tables yet"
            detail="Suggestions appear here once Iceberg tables are ingested."
          />
        )}
      </Box>
    </Card>
  )
}
SuggestionsPanel.propTypes = {
  groups: PropTypes.array.isRequired,
  loading: PropTypes.bool,
  onInsert: PropTypes.func.isRequired,
  onRun: PropTypes.func.isRequired,
}
