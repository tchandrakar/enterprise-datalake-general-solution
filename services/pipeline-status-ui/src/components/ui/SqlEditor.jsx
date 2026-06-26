// DESIGN LAYER — SqlEditor wrapper over CodeMirror 6 (@uiw/react-codemirror).
// See ./README.md. This is the ONLY module importing @uiw/react-codemirror and
// the @codemirror/* packages. Pages pass plain props
// { value, onChange, schema, onRun, height } and get a schema-aware SQL editor
// with autocomplete-as-you-type (catalog → schema → table → column + keywords)
// and Cmd/Ctrl-Enter (or Shift-Enter) to run.
//
// `schema` is a CodeMirror SQLNamespace built from the live Iceberg/Trino catalog
// (see pipelineApi.buildQuerySchema):
//   { lakehouse: { bronze: { nppes_npi_monthly: [ {label,type,detail}, … ] } } }
// When omitted/empty the editor still works — you just get keyword completion.

import PropTypes from 'prop-types'
import { useMemo, useRef } from 'react'

import CodeMirror from '@uiw/react-codemirror'
import { sql, PostgreSQL } from '@codemirror/lang-sql'
import { EditorView, keymap } from '@codemirror/view'
import { Prec } from '@codemirror/state'

import { useTheme } from './primitives'

export default function SqlEditor({
  value = '',
  onChange,
  schema,
  onRun,
  height = 220,
  placeholder = 'SELECT … FROM lakehouse.gold.provider_360 LIMIT 100',
  readOnly = false,
}) {
  const theme = useTheme()
  const dark = theme?.palette?.mode === 'dark'

  // Keep onRun in a ref so the keymap always calls the latest handler WITHOUT
  // making `extensions` depend on it — otherwise a new onRun each render would
  // reconfigure CodeMirror on every keystroke (cursor jumps / lost focus).
  const onRunRef = useRef(onRun)
  onRunRef.current = onRun

  const extensions = useMemo(() => {
    const hasSchema = schema && Object.keys(schema).length
    // Our namespace is 3-level (catalog → schema → table → columns). CodeMirror's
    // schema completion only fires for fully-qualified dotted paths, so a bare
    // table name after FROM/JOIN would surface nothing. Derive a FLAT table list
    // — labelled by bare table name, applying the fully-qualified
    // catalog.schema.table — so `FROM prac…` completes to
    // `lakehouse.silver.fhir_practitioner`. Columns still come from `schema`
    // (after `<table>.` or via an alias).
    const tables = []
    if (hasSchema) {
      for (const [cat, schemas] of Object.entries(schema)) {
        if (!schemas || typeof schemas !== 'object' || Array.isArray(schemas))
          continue
        for (const [sch, tbls] of Object.entries(schemas)) {
          if (!tbls || typeof tbls !== 'object' || Array.isArray(tbls)) continue
          for (const tbl of Object.keys(tbls)) {
            tables.push({
              label: tbl,
              type: 'type',
              detail: `${cat}.${sch}`,
              apply: `${cat}.${sch}.${tbl}`,
            })
          }
        }
      }
    }

    // Trino has no dedicated CM dialect; PostgreSQL is the closest superset
    // (double-quoted identifiers, dotted catalog.schema.table, rich keywords).
    const language = sql({
      dialect: PostgreSQL,
      schema: hasSchema ? schema : undefined,
      tables: tables.length ? tables : undefined,
      upperCaseKeywords: true,
    })

    // Run on Cmd/Ctrl-Enter and Shift-Enter; highest precedence so it wins over
    // the default newline/accept-completion bindings.
    const runKeymap = Prec.highest(
      keymap.of([
        {
          key: 'Mod-Enter',
          preventDefault: true,
          run: () => {
            onRunRef.current?.()
            return true
          },
        },
        {
          key: 'Shift-Enter',
          preventDefault: true,
          run: () => {
            onRunRef.current?.()
            return true
          },
        },
      ])
    )

    const look = EditorView.theme(
      {
        '&': {
          fontSize: '13px',
          borderRadius: '8px',
          border: `1px solid ${theme.palette.divider}`,
          backgroundColor: theme.palette.background.paper,
          overflow: 'hidden',
        },
        '&.cm-focused': {
          outline: 'none',
          borderColor: theme.palette.primary.main,
          boxShadow: `0 0 0 1px ${theme.palette.primary.main}`,
        },
        '.cm-content': {
          fontFamily: 'Roboto Mono, ui-monospace, SFMono-Regular, monospace',
          caretColor: theme.palette.primary.main,
        },
        '.cm-gutters': {
          backgroundColor: 'transparent',
          border: 'none',
          color: theme.palette.text.disabled,
        },
        '.cm-activeLine, .cm-activeLineGutter': {
          backgroundColor: 'transparent',
        },
        '.cm-tooltip.cm-tooltip-autocomplete': {
          border: `1px solid ${theme.palette.divider}`,
          borderRadius: '8px',
          backgroundColor: theme.palette.background.paper,
          boxShadow: theme.shadows?.[4] || '0 4px 16px rgba(0,0,0,0.15)',
          fontFamily: 'Roboto Mono, ui-monospace, monospace',
          fontSize: '12.5px',
        },
        '.cm-tooltip-autocomplete > ul > li[aria-selected]': {
          backgroundColor: theme.palette.primary.main,
          color: theme.palette.primary.contrastText,
        },
        '.cm-completionDetail': {
          color: theme.palette.text.secondary,
          fontStyle: 'normal',
          marginLeft: '8px',
        },
      },
      { dark }
    )

    return [language, runKeymap, look, EditorView.lineWrapping]
  }, [schema, theme, dark])

  return (
    <CodeMirror
      value={value}
      onChange={val => onChange?.(val)}
      height={`${height}px`}
      theme={dark ? 'dark' : 'light'}
      placeholder={placeholder}
      readOnly={readOnly}
      extensions={extensions}
      basicSetup={{
        lineNumbers: true,
        foldGutter: false,
        autocompletion: true,
        highlightActiveLine: false,
        highlightActiveLineGutter: false,
        bracketMatching: true,
        closeBrackets: true,
        indentOnInput: true,
      }}
    />
  )
}

SqlEditor.propTypes = {
  value: PropTypes.string,
  onChange: PropTypes.func,
  // CodeMirror SQLNamespace (catalog → schema → table → columns)
  schema: PropTypes.object,
  onRun: PropTypes.func,
  height: PropTypes.oneOfType([PropTypes.number, PropTypes.string]),
  placeholder: PropTypes.string,
  readOnly: PropTypes.bool,
}
