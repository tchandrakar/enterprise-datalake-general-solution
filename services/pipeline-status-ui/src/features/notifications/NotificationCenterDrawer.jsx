// NotificationCenterDrawer — the right-anchored "Notifications" feed.
//
// Reads the in-memory item ring + read-state from notificationsSlice (kept in
// sync by the same /events poll the toasts/native popups use — see
// notificationMiddleware). It NEVER fetches; it only renders + dispatches read
// state. Grouped by EventDto.category (All | Errors | Success), newest-first.
//
// DESIGN-LAYER RULE: this file imports UI primitives ONLY from components/ui.
// It must not import @mui/* directly.

import PropTypes from 'prop-types'
import { useMemo } from 'react'
import { useDispatch, useSelector } from 'react-redux'

import {
  Box,
  Chip,
  EmptyState,
  Icon,
  IconButton,
  SideDrawer,
  Stack,
  Tabbed,
  Tooltip,
  Typography,
} from '../../components/ui'
import {
  clearItems,
  markAllRead,
  markRead,
  selectItems,
  selectReadIds,
} from '../../redux/slices/notificationsSlice'
import { metaForCategory } from '../../lib/notifications/eventTypes'
import { formatRelativeTime } from '../../utils/formatters'

const TABS = [
  { value: 'all', label: 'All', categories: null },
  { value: 'errors', label: 'Errors', categories: ['error'] },
  { value: 'success', label: 'Success', categories: ['success'] },
]

/** A single notification row. Clicking it marks just this item read. */
function NotificationRow({ item, read, onRead }) {
  const meta = metaForCategory(item.category)
  return (
    <Box
      role="button"
      tabIndex={0}
      onClick={() => onRead(item.dedupeKey)}
      onKeyDown={e => {
        if (e.key === 'Enter' || e.key === ' ') {
          e.preventDefault()
          onRead(item.dedupeKey)
        }
      }}
      sx={{
        position: 'relative',
        cursor: 'pointer',
        px: 1.5,
        py: 1.25,
        pl: 2,
        borderRadius: 1,
        // unread rows get a coloured left accent; read rows are flush + dimmed.
        borderLeft: read
          ? '3px solid transparent'
          : `3px solid ${meta.color}`,
        backgroundColor: read ? 'transparent' : 'action.hover',
        opacity: read ? 0.72 : 1,
        '&:hover': { backgroundColor: 'action.selected' },
      }}
    >
      <Stack direction="row" gap={1.25} alignItems="flex-start">
        <Box sx={{ pt: 0.25, flexShrink: 0 }}>
          <Icon name={meta.icon} size={18} color={meta.color} />
        </Box>
        <Box sx={{ minWidth: 0, flex: 1 }}>
          <Stack
            direction="row"
            gap={1}
            alignItems="center"
            justifyContent="space-between"
          >
            <Typography
              sx={{
                fontWeight: read ? 500 : 700,
                fontSize: 13,
                lineHeight: 1.3,
                overflow: 'hidden',
                textOverflow: 'ellipsis',
                whiteSpace: 'nowrap',
              }}
            >
              {item.title || item.type || 'Notification'}
            </Typography>
            <Typography
              sx={{
                flexShrink: 0,
                fontSize: 11,
                color: 'text.secondary',
              }}
            >
              {formatRelativeTime(item.ts)}
            </Typography>
          </Stack>
          {item.detail ? (
            <Typography
              sx={{
                mt: 0.25,
                fontSize: 12,
                color: 'text.secondary',
                display: '-webkit-box',
                WebkitLineClamp: 2,
                WebkitBoxOrient: 'vertical',
                overflow: 'hidden',
              }}
            >
              {item.detail}
            </Typography>
          ) : null}
          {item.node ? (
            <Box sx={{ mt: 0.5 }}>
              <Chip
                label={item.node}
                size="small"
                variant="outlined"
                sx={{ height: 18, fontSize: 10.5 }}
              />
            </Box>
          ) : null}
        </Box>
        {!read ? (
          <Box
            aria-hidden
            sx={{
              mt: 0.5,
              flexShrink: 0,
              width: 8,
              height: 8,
              borderRadius: '50%',
              backgroundColor: meta.color,
            }}
          />
        ) : null}
      </Stack>
    </Box>
  )
}

NotificationRow.propTypes = {
  item: PropTypes.shape({
    dedupeKey: PropTypes.string.isRequired,
    category: PropTypes.string,
    type: PropTypes.string,
    title: PropTypes.string,
    detail: PropTypes.string,
    node: PropTypes.string,
    ts: PropTypes.string,
  }).isRequired,
  read: PropTypes.bool.isRequired,
  onRead: PropTypes.func.isRequired,
}

/** Scrollable, newest-first list for one tab's category filter. */
function NotificationList({ items, readSet, onRead }) {
  if (!items.length) {
    return (
      <EmptyState
        icon="bell"
        title="No notifications"
        detail="New pipeline activity will show up here as it happens."
      />
    )
  }
  return (
    <Stack gap={0.5} sx={{ pb: 1 }}>
      {items.map(item => (
        <NotificationRow
          key={item.dedupeKey}
          item={item}
          read={readSet.has(item.dedupeKey)}
          onRead={onRead}
        />
      ))}
    </Stack>
  )
}

NotificationList.propTypes = {
  items: PropTypes.arrayOf(PropTypes.object).isRequired,
  readSet: PropTypes.instanceOf(Set).isRequired,
  onRead: PropTypes.func.isRequired,
}

export default function NotificationCenterDrawer({ open, onClose }) {
  const dispatch = useDispatch()
  const items = useSelector(selectItems)
  const readIds = useSelector(selectReadIds)

  const readSet = useMemo(() => new Set(readIds), [readIds])
  const onRead = key => dispatch(markRead({ keys: [key] }))

  const tabs = useMemo(
    () =>
      TABS.map(t => ({
        value: t.value,
        label: t.label,
        render: () => {
          const filtered = t.categories
            ? items.filter(i => t.categories.includes(i.category))
            : items
          return (
            <NotificationList
              items={filtered}
              readSet={readSet}
              onRead={onRead}
            />
          )
        },
      })),
    // onRead/dispatch are stable; re-render the panels when items/read-state move.
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [items, readSet]
  )

  const header = (
    <Stack
      direction="row"
      alignItems="center"
      justifyContent="space-between"
      sx={{ width: '100%' }}
    >
      <Typography sx={{ fontWeight: 700, fontSize: 14 }}>
        Notifications
      </Typography>
      <Stack direction="row" gap={0.5} sx={{ mr: 1 }}>
        <Tooltip title="Mark all read">
          <span>
            <IconButton
              size="small"
              aria-label="mark all read"
              disabled={!items.length}
              onClick={() => dispatch(markAllRead())}
            >
              <Icon name="success" size={18} />
            </IconButton>
          </span>
        </Tooltip>
        <Tooltip title="Clear all">
          <span>
            <IconButton
              size="small"
              aria-label="clear notifications"
              disabled={!items.length}
              onClick={() => dispatch(clearItems())}
            >
              <Icon name="close" size={18} />
            </IconButton>
          </span>
        </Tooltip>
      </Stack>
    </Stack>
  )

  return (
    <SideDrawer open={open} onClose={onClose} title={header} width={420}>
      <Tabbed tabs={tabs} defaultValue="all" />
    </SideDrawer>
  )
}

NotificationCenterDrawer.propTypes = {
  open: PropTypes.bool.isRequired,
  onClose: PropTypes.func.isRequired,
}
