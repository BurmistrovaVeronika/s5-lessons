import requests
import json

with open('realization.sql', 'r', encoding='utf-8') as f:
    code = f.read()

response = requests.post(
    'http://localhost:3002',
    json={
        'code': code,
        'test': 'de05030802'
    }
)

print('STDERR:', response.json().get('stderr', ''))
print('STDOUT:', response.json().get('stdout', ''))