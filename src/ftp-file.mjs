import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { Problem, invalid, loopbackAddress, text } from './shared.mjs';

const run = promisify(execFile);
const maxFileBytes = 8 * 1024 * 1024;

export async function fetchFtpFile(location) {
  text(location, 'location');
  let url;
  try {
    url = new URL(location);
  } catch {
    throw invalid('Expected an FTP or FTPS file URL');
  }
  if ((url.protocol !== 'ftp:' && url.protocol !== 'ftps:') || !url.hostname || url.pathname.endsWith('/')) {
    throw invalid('Expected an FTP or FTPS file URL');
  }

  const args = [
    '--disable', '--silent', '--show-error', '--fail', '--globoff', '--noproxy', '*',
    '--proto', '=ftp,ftps', '--ftp-skip-pasv-ip', '--max-time', '12',
    '--max-filesize', String(maxFileBytes), '--output', '-',
  ];
  if (url.protocol === 'ftp:') {
    const local = await loopbackAddress(url.hostname).catch(() => undefined);
    if (!local) {
      args.push('--ssl-reqd');
    } else if (url.hostname === 'localhost') {
      const address = local.includes(':') ? `[${local}]` : local;
      args.push('--resolve', `localhost:${url.port || '21'}:${address}`);
    }
  } else {
    args.push('--ssl-reqd');
  }
  try {
    const { stdout } = await run('curl', [...args, '--url', url.href], {
      encoding: 'buffer', maxBuffer: maxFileBytes, timeout: 13_000, windowsHide: true,
    });
    return stdout;
  } catch (error) {
    if (error.code === 'ENOENT') throw new Problem(503, 'ftp_unavailable', 'FTP fetching requires curl on PATH');
    if (error.code === 63 || error.code === 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER') {
      throw new Problem(413, 'file_too_large', 'FTP download exceeds the 8 MiB local API limit');
    }
    const detail = typeof error.code === 'number' ? ` (curl exit ${error.code})` : '';
    throw new Problem(502, 'ftp_fetch_failed', 'Could not fetch the FTP file' + detail);
  }
}
