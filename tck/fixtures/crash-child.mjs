import { existsSync, writeFileSync } from "node:fs";

const [mock, probe] = process.argv.slice(2);
async function post(url) {
  const response = await fetch(url, { method: "POST", body: "{}" });
  if (!response.ok) throw new Error(String(response.status));
  await response.text();
}

if (existsSync("started")) {
  // Deliberately different counts on restart to expose coupled counters.
  await post(mock + "/chat/completions");
  await post(mock + "/chat/completions");
  await post(probe + "/tool");
} else {
  writeFileSync("started", "1");
  await post(mock + "/chat/completions");
  writeFileSync("answered", "1");
  await post(probe + "/tool");
  await post(probe + "/mutation");
  writeFileSync("result", "1");
  await post(probe + "/committed");
}
