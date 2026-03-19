import clickhouse_connect

client = clickhouse_connect.get_client(
    host='localhost',
    port=8123,
    username='dbuser',
    password='dbpassword'
)

result = client.query('SELECT 1')
print(result.result_rows)