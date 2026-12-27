import { build, context } from "esbuild-wasm";
import fs from "node:fs";
import { performance } from "node:perf_hooks";
const start = performance.now();
const outputArg = process.argv.find((arg) => arg.startsWith("--outdir="));
const outputDir = outputArg ? outputArg.slice("--outdir=".length) : "dist";
if (!outputDir) throw new Error("Output directory must not be empty");
// Private research is available only in the explicitly local watch build.
const privateResearch = process.argv.includes("--watch") && process.env.FG_ENABLE_PRIVATE_RESEARCH === "1";
const researchIsolation = {
  name: "private-research-isolation",
  setup(build) {
    if (!privateResearch) {
      build.onResolve({ filter: /^\.\/research\.json$/ }, () => ({ path: "disabled", namespace: "private-research-disabled" }));
      build.onLoad({ filter: /.*/, namespace: "private-research-disabled" }, () => ({ contents: "export default null", loader: "js" }));
    }
  },
};
const opts = {
  entryPoints: ["main.tsx"],
  plugins: [researchIsolation],
  bundle: true,
  metafile: true,
  minify: true,
  outdir: outputDir,
  loader: { ".woff2": "file" },
  define: {
    "import.meta.env.VITE_PRIVATE_RESEARCH": JSON.stringify(privateResearch),
    "import.meta.env.VITE_FIXTURE": JSON.stringify(
      process.env.FG_FIXTURE || "false",
    ),
  },
};
fs.mkdirSync(outputDir, { recursive: true });
fs.writeFileSync(
  `${outputDir}/index.html`,
  fs
    .readFileSync("index.html", "utf8")
    .replace("/main.tsx", "/main.js")
    .replace("</head>", '<link rel="stylesheet" href="/main.css"></head>'),
);
if (process.argv.includes("--watch")) {
  const ctx = await context(opts);
  await ctx.watch();
} else {
  const result = await build(opts);
  if (Object.keys(result.metafile.inputs).some((name) => /(^|[\\/])research\.json$/.test(name))) {
    throw new Error("Private research input appeared in the production build");
  }
}
console.log("Bundle ms", Math.round(performance.now() - start));
