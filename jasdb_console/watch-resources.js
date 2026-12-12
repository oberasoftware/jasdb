const { cpSync, watch } = require('node:fs');
const { join } = require('node:path');

const source = join(__dirname, 'src/main/resources');
const destination = join(__dirname, 'target/classes');
const copyResources = () => cpSync(source, destination, { recursive: true });

let timer;
watch(source, { recursive: true }, () => {
    clearTimeout(timer);
    timer = setTimeout(copyResources, 50);
});
copyResources();
