import { readFileSync } from "fs";
import deckyPlugin from "@decky/rollup";
import replace from "@rollup/plugin-replace";

const pkg = JSON.parse(readFileSync("./package.json", "utf-8"));

export default deckyPlugin({
    input: './src/index.tsx',
    external: ['react', 'react-dom'],
    plugins: [
        // Version shown in Settings always matches package.json.
        replace({
            preventAssignment: true,
            values: { __PLUGIN_VERSION__: JSON.stringify(pkg.version) },
        }),
    ],
});
