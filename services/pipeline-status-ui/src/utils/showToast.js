// Copied verbatim from mcheck-provider-web-ui-v2/src/utils/showToast.js
import { enqueueSnackbar } from 'notistack'

const showToast = ({
  type,
  message = 'success',
  component,
  persist,
  anchorOrigin,
}) => {
  if (!message || typeof message !== 'string') {
    return
  }

  enqueueSnackbar({
    variant: type,
    message,
    autoHideDuration: 3000,
    action: component,
    persist,
    ...(anchorOrigin && { anchorOrigin }),
  })
}

export default showToast
