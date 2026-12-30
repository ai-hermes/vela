import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const consoleRoot = join(dirname(fileURLToPath(import.meta.url)), '..');
const repoRoot = join(consoleRoot, '..');
const read = (relativePath: string) => readFileSync(join(consoleRoot, relativePath), 'utf8');
const readRepo = (relativePath: string) => readFileSync(join(repoRoot, relativePath), 'utf8');

test('Dockerfile installs without lifecycle scripts and runs nginx as non-root on 8080', () => {
  const dockerfile = read('Dockerfile');

  assert.match(dockerfile, /RUN npm ci --ignore-scripts\b/);
  assert.match(dockerfile, /^USER 101:101$/m);
  assert.match(dockerfile, /^EXPOSE 8080$/m);
  assert.match(dockerfile, /127\.0\.0\.1:8080\/healthz/);
  assert.match(dockerfile, /^ENTRYPOINT \[\]$/m);
});

test('nginx config listens on unprivileged 8080 and keeps temp paths under /tmp', () => {
  const nginxConf = read('nginx.conf');
  const nginxMainConf = read('nginx.main.conf');

  assert.match(nginxConf, /^\s*listen 8080;/m);
  assert.match(nginxConf, /^\s*listen \[::\]:8080;/m);
  assert.doesNotMatch(nginxConf, /^\s*listen (?:\[::\]:)?80;/m);
  for (const tempPath of [
    'client_body_temp_path',
    'proxy_temp_path',
    'fastcgi_temp_path',
    'uwsgi_temp_path',
    'scgi_temp_path',
  ]) {
    assert.match(nginxConf, new RegExp(`${tempPath}\\s+/tmp/`));
  }

  assert.match(nginxMainConf, /pid \/tmp\/nginx\.pid;/);
  assert.doesNotMatch(nginxMainConf, /^\s*user\s+/m);

  // Existing routes, headers, and proxy contract remain intact.
  assert.match(nginxConf, /location = \/healthz/);
  assert.match(nginxConf, /location \/api\//);
  assert.match(nginxConf, /^resolver 10\.96\.0\.10 ipv6=off valid=30s;$/m);
  const apiLocationStart = nginxConf.indexOf('location /api/ {');
  const assetsLocationStart = nginxConf.indexOf('location /assets/ {');
  assert.ok(apiLocationStart >= 0 && assetsLocationStart > apiLocationStart);
  const apiLocation = nginxConf.slice(apiLocationStart, assetsLocationStart);
  assert.match(
    apiLocation,
    /set \$control_plane control-plane\.vela-control-plane\.svc\.cluster\.local:8080;/,
  );
  assert.match(apiLocation, /rewrite \^\/api\/\(\.\*\)\$ \/\$1 break;/);
  assert.match(apiLocation, /proxy_pass http:\/\/\$control_plane;/);
  assert.doesNotMatch(apiLocation, /proxy_pass http:\/\/control-plane\./);
  assert.match(nginxConf, /location \/assets\//);
  assert.match(nginxConf, /try_files \$uri \$uri\/ \/index\.html;/);
  for (const header of [
    'X-Content-Type-Options nosniff',
    'X-Frame-Options DENY',
    'Referrer-Policy no-referrer',
  ]) {
    assert.match(nginxConf, new RegExp(header.replace(/ /g, '\\s+')));
  }
});

test('console manifest runs non-root with Service 80 targeting container port 8080', () => {
  const manifest = read('deploy/kubernetes/console.yaml');

  assert.match(manifest, /containerPort: 8080/);
  assert.match(manifest, /^  ports:\n    - name: http\n      port: 80\n      targetPort: http$/m);
  assert.match(manifest, /automountServiceAccountToken: false/);
  assert.match(manifest, /runAsNonRoot: true/);
  assert.match(manifest, /runAsUser: 101/);
  assert.match(manifest, /runAsGroup: 101/);
  assert.match(manifest, /allowPrivilegeEscalation: false/);
  assert.match(manifest, /drop: \[ALL\]/);
  assert.match(manifest, /readOnlyRootFilesystem: true/);
  assert.match(manifest, /mountPath: \/tmp/);
  assert.match(manifest, /command: \["nginx", "-g", "daemon off;"\]/);
  // NetworkPolicy ingress is the Pod port (8080), not the Service port (80).
  const networkPolicy = manifest.slice(manifest.indexOf('kind: NetworkPolicy'));
  assert.match(networkPolicy, /ports:\n\s+- protocol: TCP\n\s+port: 8080/);
  assert.doesNotMatch(networkPolicy, /ports:\n\s+- protocol: TCP\n\s+port: 80\n/);
});

test('gateway egress NetworkPolicy targets the console Pod port, not Service 80', () => {
  const consoleManifest = read('deploy/kubernetes/console.yaml');
  const containerPort = consoleManifest.match(/containerPort:\s*(\d+)/)?.[1];
  assert.equal(containerPort, '8080');
  const gateway = readRepo('control-plane/deploy/kubernetes/gateway.yaml');
  const allowGateway = gateway.slice(gateway.indexOf('name: allow-gateway'));
  const egressPort = allowGateway.match(/app: console[\s\S]*?ports:\s*\n\s*- \{protocol: TCP, port: (\d+)\}/)?.[1];
  assert.equal(egressPort, containerPort);
});
