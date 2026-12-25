// The functions in Hyper: SQL on the hyperdb-wasm of the SDK, which installs the extension like an application does.

export default ({ sql, server, assertEqual }) => {
    const query = statement => sql(`SELECT * FROM trino('${statement}', '${server}', 'tester', 'tpch', 'tiny')`);

    describe('trino in Hyper', () => {
        it('queries over HTTP', async () => {
            const { columns, rows } = await query('SELECT id, country FROM customers');
            assertEqual(columns, ['id', 'country'], 'the columns');
            assertEqual(rows, [['1', 'Austria'], ['2', null]], 'the rows');
        });

        it('keeps the columns of an empty result', async () => {
            const { columns, rows } = await query('SELECT id, country FROM customers WHERE false');
            assertEqual([columns, rows], [['id', 'country'], []], 'only columns');
        });
    });
};
