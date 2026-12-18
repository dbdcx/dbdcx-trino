// The SDK runs the Wasm component in workers on an origin separate from the gateway.
export default ({ run, server, assertEqual }) => {
    const query = sql => run({ name: 'trino', arguments: [sql, server, 'tester', 'tpch', 'tiny'] });

    describe('Trino Gateway', () => {
        it('plans through CORS and follows queued and executing pages', async () => {
            const result = await query('SELECT id, country FROM customers');
            assertEqual(result.columns, ['id', 'country'], 'planned columns');
            assertEqual(result.rows, [['1', 'Austria'], ['2', null]], 'both pages in order');
            assertEqual(result.liveRequests, 0, 'all requests were dropped');
        });

        it('keeps the planned schema for an empty result', async () => {
            const result = await query('SELECT id, country FROM customers WHERE false');
            assertEqual(result.columns, ['id', 'country'], 'planned columns');
            assertEqual(result.rows, [], 'empty result');
            assertEqual(result.liveRequests, 0, 'all requests were dropped');
        });
    });
};
