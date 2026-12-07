# python script to obtain some extra electricity data from the 
# raw data captured from the Octopus, Enphase and Anker APIs

import argparse
import datetime
import os
import sys
import logging
import ssl
import configparser
from paho.mqtt.publish import multiple
from paho.mqtt import subscribe as mqtt_subscribe

log = logging.getLogger('octopus_misc')


def readFromMQ(topic, broker):
    messages = mqtt_subscribe.simple(topic, msg_count=1, hostname=broker)
    return messages.payload.decode()

def getLatestConsumption(cfg):
    """
    Collect some data from MQ and publish a total back
    """
    topiclist = ['anker/battery/curr/battery_power', 'anker/power/curr/pv_power',
                 'envoy/storage_watts','envoy/pv_watts','envoy/grid_watts']

    log.info('connecting to MQ')
    broker = cfg['mqtt']['broker']
    mqport = int(cfg['mqtt']['mqport'])
    topic  = 'house/electricity'
    auth = {'username': cfg['mqtt']['username'], 'password': cfg['mqtt']['password']}
    clientid = 'houseenergy'
    if int(mqport) == 8883:
        tls = {'ca_certs':None, 'cert_reqs':ssl.CERT_REQUIRED, 'tls_version':ssl.PROTOCOL_TLS}
    else:
        tls = None

    log.info('getting data')
    anker_batt = readFromMQ(topiclist[0], broker)
    anker_pvar = readFromMQ(topiclist[1], broker)
    envoy_batt = readFromMQ(topiclist[2], broker)
    envoy_pvar = readFromMQ(topiclist[3], broker)
    envoy_grid = readFromMQ(topiclist[4], broker)

    anker_batt = float(anker_batt)
    anker_pvar = float(anker_pvar)
    envoy_batt = float(envoy_batt)
    envoy_pvar = float(envoy_pvar)
    envoy_grid = float(envoy_grid)
        
    consumption = max(0, anker_batt + envoy_batt) +(anker_pvar + envoy_pvar) + envoy_grid
    consumption = round(consumption, 1)
    msgs = []   
    msgs.append((f'{topic}/HouseConsumption', consumption, 1, True))
    msgs.append((f'{topic}/total_batt', anker_batt + envoy_batt, 1, True))
    msgs.append((f'{topic}/total_pv', anker_pvar + envoy_pvar, 1, True))
    msgs.append((f'{topic}/batt_drain', max(0.0, anker_batt + envoy_batt), 1, True))
    msgs.append((f'{topic}/lastupdate', datetime.datetime.now(tz=datetime.timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%fZ'), 1, True))
    log.info(msgs)
    multiple(msgs=msgs, hostname=broker, port=int(mqport), client_id=clientid, keepalive=60, auth=auth, tls=tls)
    log.info('done')


if __name__ == '__main__':

    arg_parser = argparse.ArgumentParser(description='Perform various actions with energy data in InfluxDB')
    arg_parser.add_argument('action' , metavar='ACTION', type=str, help='action to perform')
    arg_parser.add_argument('item', metavar='ITEM', type=str, help='item to act on')
    cml_args = arg_parser.parse_args()

    cfg = configparser.ConfigParser()
    here = os.path.split(__file__)[0]
    cfg.read(os.path.join(here, './config.ini'))
    
    datadir = os.path.expanduser(cfg['site']['datadir'])
    logdir = os.path.expanduser(cfg['site']['logdir'])
    os.makedirs(datadir, exist_ok=True)
    os.makedirs(logdir, exist_ok=True)

    logname=os.path.join(logdir, 'energy_extras.log')
    log.setLevel(logging.INFO)
    fh = logging.FileHandler(logname, 'a+')
    fh.setLevel(logging.DEBUG)
    formatter = logging.Formatter(fmt='%(asctime)s-%(levelname)s-%(module)s-line:%(lineno)d - %(message)s', datefmt='%Y-%m-%d %H:%M:%S')
    fh.setFormatter(formatter)
    log.addHandler(fh)

    ch = logging.StreamHandler(sys.stdout)
    ch.setLevel(logging.DEBUG)
    ch.setFormatter(formatter)
    log.addHandler(ch)

    log.info('Starting')

    action = cml_args.action.lower()
    if action == 'updatehousepower':
        getLatestConsumption(cfg)
    log.info('done')
