"""Live HTTP exercise. Credentials stay in a private mounted file, never stdout."""
import json
import urllib.error
import urllib.request
import uuid
from pathlib import Path

accounts = json.loads(Path('/credentials/demo.json').read_text())['accounts']

def call(role, method, path, body=None, expected=200):
    headers = {'Authorization': 'Bearer ' + accounts[role]['token']}
    if method != 'GET':
        headers.update({'Idempotency-Key': str(uuid.uuid4()), 'Content-Type': 'application/json'})
    request = urllib.request.Request('http://app:8080/api/v1' + path, method=method,
        data=None if body is None else json.dumps(body).encode(), headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            status, raw = response.status, response.read()
    except urllib.error.HTTPError as error:
        status, raw = error.code, error.read()
    assert status == expected, f'{method} {path}: HTTP {status}, expected {expected}'
    return json.loads(raw) if raw else None

customer = product = order = None
try:
    customer = call('a.admin', 'POST', '/customers', {'name':'Smoke customer','email':'smoke@example.test'})
    product = call('a.admin', 'POST', '/products', {'sku':str(uuid.uuid4()),'name':'Smoke product','description':'Isolated validation record','price':12.50,'stock':2})
    order = call('a.admin', 'POST', '/orders', {'customerId':customer['id'],'lines':[{'productId':product['id'],'quantity':1}]})
    assert order['total'] == 12.5 and order['lines'][0]['productName'] == 'Smoke product'
    call('b.admin', 'GET', '/orders/' + order['id'], expected=404)
    call('a.customer', 'GET', '/orders/' + order['id'], expected=404)
    call('a.customer', 'POST', '/products', {'sku':'forbidden','name':'Forbidden','description':'','price':1,'stock':1}, expected=403)
    cancelled = call('a.admin', 'PUT', '/orders/' + order['id'] + '/status', {'version':order['version'],'status':'CANCELLED'})
    assert cancelled['status'] == 'CANCELLED'
    assert call('a.admin','GET','/products/'+product['id'])['stock'] == 2
    print('Live catalog, transactional order, cancellation, stock and tenant/role checks passed.')
finally:
    if order:
        current = call('a.admin','GET','/orders/'+order['id'])
        if current['status'] in ('CREATED','CONFIRMED'):
            call('a.admin','PUT','/orders/'+order['id']+'/status',{'version':current['version'],'status':'CANCELLED'})
    if product:
        current = call('a.admin','GET','/products/'+product['id'])
        call('a.admin','DELETE','/products/'+product['id']+'?version='+str(current['version']))
    if customer:
        call('a.admin','DELETE','/customers/'+customer['id']+'?version='+str(customer['version']))
