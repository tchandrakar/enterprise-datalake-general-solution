import { useEffect } from 'react'
import PropTypes from 'prop-types'

import { useGetTableQuery } from '../../redux/services/pipelineApi'

/**
 * Headless loader — renders nothing. One instance is mounted per source so each
 * can legally call the `useGetTableQuery` hook (rules-of-hooks forbid calling it
 * in a loop inside the parent). When the source's column schema arrives it
 * reports `(alias, [{name,type,nullable}])` up to the parent, which collects the
 * map and seeds pass-through rows / drives the coverage gate.
 *
 * `source.table` is "<namespace>.<table>"; we split it to fetch. The effect keys
 * on the resolved column list + alias so a re-fetch or alias rename re-reports.
 */
export default function SourceColumnsLoader({ source, onColumns }) {
  const [namespace, table] = (source.table || '').split('.')
  const { data } = useGetTableQuery(
    { namespace, table },
    { skip: !namespace || !table }
  )

  const alias = source.alias || ''
  const columns = data?.columns

  useEffect(() => {
    if (!alias || !columns) return
    onColumns(
      alias,
      columns.map(c => ({
        name: c.name,
        type: c.type,
        nullable: c.nullable,
      }))
    )
    // onColumns is a stable useCallback in the parent; columns identity changes
    // only when the fetched schema does.
  }, [alias, columns, onColumns])

  return null
}
SourceColumnsLoader.propTypes = {
  source: PropTypes.object.isRequired,
  onColumns: PropTypes.func.isRequired,
}
