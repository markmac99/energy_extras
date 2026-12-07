# script to publish sensor config for homeAssistant

import json
from paho.mqtt.publish import multiple, single
import ssl


def readConfig():
    broker = 'metsatpi'
    username = 'sensors'
    passwd = 'mqsenspass'
    mqport = 1883
    return broker, mqport, username, passwd


def createSensorPayload(sens):
      payload={
            "unique_id": f"{sens['id']}", 
            "name": f"{sens['name']}",
            "state_topic": f"{sens['topic']}",
            "device_class": "sens['deviceclass']",
            "unit_of_measurement": f"{sens['units']}",
            "value_template": f"{{ sens['template'] }}",
            "device": {
                "name": "Heat pump",
                "identifiers": [
                     "hp_1231232"
                     ],
            },
            "optimistic": False,
            "qos": 0,
            "retain": True
      }
      payload=json.dumps(payload) #convert to JSON
      return payload

if __name__ == '__main__':

      broker, mqport, username, passwd = readConfig()
      auth = {'username': username, 'password': passwd}
      clientid = 'houseenergy'
      if int(mqport) == 8883:
            tls = {'ca_certs':None, 'cert_reqs':ssl.CERT_REQUIRED, 'tls_version':ssl.PROTOCOL_TLS}
      else:
            tls = None

      sens = {}
      sens['id'] = 'test'
      sens['name'] = 'test sensor'
      sens['topic'] = 'foo/bar'
      sens['deviceclass'] = ''
      sens['units'] = ''
      sens['template'] = ''
      sens['devices'] = {"name", }

      payload = createSensorPayload(sens)
      
      topic = f'homeassistant/sensor/{sens["id"]}/config'


      single(topic, payload, qos=1, retain=True, hostname=broker, port=int(mqport), client_id=clientid, keepalive=60, auth=auth, tls=tls)
