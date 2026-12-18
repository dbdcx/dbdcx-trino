// Run against the local Gateway stack. This tests the HTTP boundary separately from the extension.
const assert = require('node:assert/strict');
const { once } = require('node:events');
const http = require('node:http');
const { test } = require('node:test');
const { chromium } = require('playwright-core');

const gateway = 'http://127.0.0.1:18083';

async function openPage(t, browser, port) {
    const site = http.createServer((_, response) => {
        response.writeHead(200, { 'Content-Type': 'text/html' });
        response.end('<!doctype html><title>Trino CORS</title>');
    });
    t.after(() => site.close());
    site.listen(port, '127.0.0.1');
    await once(site, 'listening');
    const page = await browser.newPage();
    await page.goto('http://127.0.0.1:' + site.address().port);
    return page;
}

test('cross-origin Trino Gateway', { timeout: 60000 }, async t => {
    const browser = await chromium.launch();
    t.after(() => browser.close());
    const page = process.env.TRINO_SHELL ? await browser.newPage() : await openPage(t, browser, 18082);
    if (process.env.TRINO_SHELL) await page.goto('http://127.0.0.1:18082/');
    const other = await openPage(t, browser, 0);

    const query = (sql, cancel = false) => page.evaluate(async ({ gateway, sql, cancel }) => {
        const headers = {
            'X-Trino-User': 'local',
            'X-Trino-Source': 'dbdcx',
            'X-Trino-Client-Capabilities': 'PARAMETRIC_DATETIME',
            'X-Trino-Catalog': 'tpch',
            'X-Trino-Schema': 'tiny',
        };
        async function send(url, method, body) {
            const target = new URL(url);
            const statement = '/v1/statement';
            const validPath = method === 'POST'
                ? target.pathname === statement
                : target.pathname.startsWith(statement + '/');
            if (target.origin !== gateway || !validPath) {
                throw new Error('Unexpected Trino URL: ' + url);
            }
            const response = await fetch(url, { method, headers, body, redirect: 'error', credentials: 'omit' });
            if (!response.ok) throw new Error(response.status + ' ' + await response.text());
            return response;
        }

        let response = await send(gateway + '/v1/statement', 'POST', sql);
        const rows = [];
        let pages = 0;
        const session = {};
        for (;;) {
            for (const name of ['catalog', 'schema']) {
                const value = response.headers.get('X-Trino-Set-' + name);
                if (value) session[name] = value;
            }
            const result = await response.json();
            if (result.error) return { error: result.error.errorName };
            if (result.data) rows.push(...result.data);
            if (!result.nextUri) return { rows, pages, session };
            if (cancel) return { status: (await send(result.nextUri, 'DELETE')).status };
            response = await send(result.nextUri, 'GET');
            pages++;
        }
    }, { gateway, sql, cancel });

    await t.test('reads a result through the gateway including nextUri', async () => {
        const result = await query('SELECT count(*) FROM nation');
        assert.deepEqual(result.rows, [[25]]);
        assert.ok(result.pages > 0);
    });

    await t.test('exposes Trino catalog and schema changes', async () => {
        assert.deepEqual((await query('USE tpch.tiny')).session, { catalog: 'tpch', schema: 'tiny' });
    });

    await t.test('makes HTTP errors readable when the user header is missing', async () => {
        const status = await page.evaluate(async gateway => {
            const response = await fetch(gateway + '/v1/statement', { method: 'POST', body: 'SELECT 1' });
            return response.status;
        }, gateway);
        assert.equal(status, 401);
    });

    await t.test('reads Trino query errors', async () => {
        assert.equal((await query('SELECT 1 / 0')).error, 'DIVISION_BY_ZERO');
    });

    await t.test('cancels the queued query', async () => {
        assert.equal((await query('SELECT * FROM lineitem', true)).status, 204);
    });

    async function blocked(site, path, method, extra = {}) {
        const result = await site.evaluate(async ({ url, method, extra }) => {
            try {
                const response = await fetch(url, {
                    method,
                    headers: { 'X-Trino-User': 'local', ...extra },
                    body: method === 'POST' ? 'SELECT 1' : undefined,
                });
                return response.status;
            } catch (error) {
                return error.name;
            }
        }, { url: gateway + path, method, extra });
        assert.equal(result, 'TypeError', 'browser must refuse cross-origin access');
    }

    await t.test('rejects a second origin', () => blocked(other, '/v1/statement', 'POST'));
    await t.test('rejects unlisted headers', () =>
        blocked(page, '/v1/statement', 'POST', { 'X-Not-Allowed': '1' }));
    await t.test('keeps the gateway API private', () => blocked(page, '/api/public/backends', 'GET'));
});
