// DESIGN LAYER — semantic icon adapter. See ./README.md.
//
// Pages reference icons by app-stable semantic name (`<Icon name="pipeline" />`)
// rather than importing from @mui/icons-material. This is the only module that
// imports the MUI icon set, so reskinning swaps the whole icon vocabulary here.

import PropTypes from 'prop-types'

import DashboardIcon from '@mui/icons-material/DashboardOutlined'
import AccountTreeIcon from '@mui/icons-material/AccountTreeOutlined'
import TableChartIcon from '@mui/icons-material/TableChartOutlined'
import SearchIcon from '@mui/icons-material/SearchOutlined'
import SettingsIcon from '@mui/icons-material/SettingsOutlined'
import HistoryIcon from '@mui/icons-material/HistoryOutlined'
import HubIcon from '@mui/icons-material/HubOutlined'
import MemoryIcon from '@mui/icons-material/MemoryOutlined'
import RefreshIcon from '@mui/icons-material/Refresh'
import NotificationsIcon from '@mui/icons-material/NotificationsOutlined'
import NotificationsActiveIcon from '@mui/icons-material/NotificationsActiveOutlined'
import NotificationsOffIcon from '@mui/icons-material/NotificationsOffOutlined'
import CloseIcon from '@mui/icons-material/Close'
import MenuIcon from '@mui/icons-material/Menu'
import MenuOpenIcon from '@mui/icons-material/MenuOpen'
import CheckCircleIcon from '@mui/icons-material/CheckCircleOutline'
import WarningIcon from '@mui/icons-material/WarningAmberOutlined'
import ErrorIcon from '@mui/icons-material/ErrorOutline'
import PauseCircleIcon from '@mui/icons-material/PauseCircleOutline'
import CircleIcon from '@mui/icons-material/RadioButtonUncheckedOutlined'
import CommitIcon from '@mui/icons-material/CommitOutlined'
import PlayArrowIcon from '@mui/icons-material/PlayArrow'
import StopIcon from '@mui/icons-material/Stop'
import ReplayIcon from '@mui/icons-material/Replay'
import StorageIcon from '@mui/icons-material/Storage'
import FolderIcon from '@mui/icons-material/FolderOutlined'
import InputIcon from '@mui/icons-material/InputOutlined'
import TransformIcon from '@mui/icons-material/TransformOutlined'
import AutoAwesomeIcon from '@mui/icons-material/AutoAwesomeOutlined'
import BoltIcon from '@mui/icons-material/BoltOutlined'
import OpenInNewIcon from '@mui/icons-material/OpenInNew'
import ArrowBackIcon from '@mui/icons-material/ArrowBack'
import CloudOffIcon from '@mui/icons-material/CloudOffOutlined'
import InboxIcon from '@mui/icons-material/InboxOutlined'
import EditIcon from '@mui/icons-material/EditOutlined'
import AddIcon from '@mui/icons-material/Add'
import DeleteIcon from '@mui/icons-material/DeleteOutline'
import SaveIcon from '@mui/icons-material/SaveOutlined'
import LightModeIcon from '@mui/icons-material/LightModeOutlined'
import DarkModeIcon from '@mui/icons-material/DarkModeOutlined'

// name -> MUI icon component
export const Icons = {
  // nav
  overview: DashboardIcon,
  pipeline: AccountTreeIcon,
  tables: TableChartIcon,
  query: SearchIcon,
  jobs: MemoryIcon,
  kafka: HubIcon,
  snapshots: HistoryIcon,
  settings: SettingsIcon,
  // shell
  refresh: RefreshIcon,
  bell: NotificationsIcon,
  bellActive: NotificationsActiveIcon,
  bellOff: NotificationsOffIcon,
  close: CloseIcon,
  menu: MenuIcon,
  menuOpen: MenuOpenIcon,
  openInNew: OpenInNewIcon,
  back: ArrowBackIcon,
  // status
  success: CheckCircleIcon,
  warning: WarningIcon,
  error: ErrorIcon,
  paused: PauseCircleIcon,
  circle: CircleIcon,
  // domain
  commit: CommitIcon,
  start: PlayArrowIcon,
  stop: StopIcon,
  replay: ReplayIcon,
  storage: StorageIcon,
  // node kinds (DAG)
  source: FolderIcon,
  service: InputIcon,
  topic: HubIcon,
  spark_streaming: TransformIcon,
  spark_batch: AutoAwesomeIcon,
  table: TableChartIcon,
  trino: BoltIcon,
  // empty / error states
  cloudOff: CloudOffIcon,
  inbox: InboxIcon,
  // builder / editing
  edit: EditIcon,
  add: AddIcon,
  delete: DeleteIcon,
  save: SaveIcon,
  transforms: TransformIcon,
  // theme
  light: LightModeIcon,
  dark: DarkModeIcon,
}

export default function Icon({
  name,
  size = 20,
  color = 'inherit',
  sx = {},
  ...rest
}) {
  const Cmp = Icons[name] || Icons.circle
  return (
    <Cmp fontSize="inherit" sx={{ fontSize: size, color, ...sx }} {...rest} />
  )
}

Icon.propTypes = {
  name: PropTypes.string.isRequired,
  size: PropTypes.oneOfType([PropTypes.number, PropTypes.string]),
  color: PropTypes.string,
  sx: PropTypes.object,
}
