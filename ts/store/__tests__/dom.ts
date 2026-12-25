import { JSDOM } from 'jsdom';

// A document for hook tests; imported before React DOM, which probes for one
// as it loads.
const { window } = new JSDOM('<!doctype html><html><body></body></html>');
Object.assign(globalThis, { window, document: window.document });
