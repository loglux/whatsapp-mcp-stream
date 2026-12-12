// Prints the newest published suite version if it is newer than the pinned one.
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";

const name = "@modelcontextprotocol/conformance";
const pinned = JSON.parse(
  readFileSync(new URL("./package.json", import.meta.url), "utf8"),
).devDependencies[name];
const view = (field) =>
  JSON.parse(
    execFileSync("npm", ["view", name, field, "--json"], { encoding: "utf8" }),
  );
const published = view("time");
const newest = Object.values(view("dist-tags")).sort(
  (a, b) => Date.parse(published[b]) - Date.parse(published[a]),
)[0];
if (Date.parse(published[newest]) > Date.parse(published[pinned])) {
  console.log(newest);
}
