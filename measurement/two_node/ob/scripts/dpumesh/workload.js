import exec from 'k6/execution';
import workload, { options as originalOptions, handleSummary } from './boutique.js';

export const options = originalOptions;
export { handleSummary };

export default function () {
  if (exec.scenario.iterationInTest === 0) {
    console.log(`DMESH_K6_START ${exec.scenario.startTime}`);
  }
  workload();
}
