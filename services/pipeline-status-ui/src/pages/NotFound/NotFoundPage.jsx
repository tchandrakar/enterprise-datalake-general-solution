import { useNavigate } from 'react-router-dom'

import { Box, Button, Stack, Typography } from '../../components/ui'
import usePageTitle from '../../hooks/usePageTitle'

export default function NotFoundPage() {
  usePageTitle('Not found')
  const navigate = useNavigate()
  return (
    <Box
      sx={{
        height: 'calc(100vh - 120px)',
        display: 'flex',
        alignItems: 'center',
        justifyContent: 'center',
      }}
    >
      <Stack alignItems="center" gap={1.5}>
        <Typography
          sx={{
            fontSize: 64,
            fontWeight: 800,
            color: 'primary.main',
            lineHeight: 1,
          }}
        >
          404
        </Typography>
        <Typography sx={{ fontWeight: 600 }}>
          This page does not exist.
        </Typography>
        <Typography sx={{ color: 'text.secondary', fontSize: 13 }}>
          The URL you requested is not part of the control plane.
        </Typography>
        <Button
          variant="contained"
          onClick={() => navigate('/')}
          sx={{ mt: 1 }}
        >
          Back to Overview
        </Button>
      </Stack>
    </Box>
  )
}
