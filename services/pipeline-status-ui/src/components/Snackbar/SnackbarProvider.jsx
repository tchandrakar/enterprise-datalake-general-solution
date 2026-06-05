// Toast feed provider (notistack). notistack is a framework/util library (not a
// design system), so importing it here is allowed by the ui/ contract. The
// close button and the info-variant tint use design-layer primitives/tokens.
import { useRef } from 'react'
import PropTypes from 'prop-types'
import {
  SnackbarProvider as NotistackProvider,
  closeSnackbar,
  MaterialDesignContent,
} from 'notistack'

import { IconButton, Icon, styled } from '../ui'

// Tint the info variant to the brand blue. Other variants use notistack defaults
// (success/warning/error) which already track sensible colors.
const StyledContent = styled(MaterialDesignContent)(({ theme }) => ({
  '&.notistack-MuiContent-info': {
    backgroundColor: '#EAF0FE',
    color: theme.palette.primary.main,
  },
}))

export default function SnackbarProvider({ children = null, maxSnack = 5 }) {
  const ref = useRef(null)
  return (
    <NotistackProvider
      ref={ref}
      maxSnack={maxSnack}
      preventDuplicate
      autoHideDuration={3000}
      variant="success"
      anchorOrigin={{ vertical: 'bottom', horizontal: 'right' }}
      Components={{ info: StyledContent }}
      action={snackbarId => (
        <IconButton
          size="small"
          onClick={() => closeSnackbar(snackbarId)}
          sx={{ p: 0.5 }}
        >
          <Icon name="close" size={16} color="inherit" />
        </IconButton>
      )}
    >
      {children}
    </NotistackProvider>
  )
}

SnackbarProvider.propTypes = {
  children: PropTypes.node,
  maxSnack: PropTypes.number,
}
