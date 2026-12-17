# Copyright 2026 Nokia
# Licensed under the BSD 3-Clause License.
# SPDX-License-Identifier: BSD-3-Clause

'''
@author: Joerg.Abendroth
@author: norbert.goetze
'''

from Interface.Get import Get
from Interface.Post import Post
from kafka import KafkaConsumer, TopicPartition

from Classes.ConfigHandler import ConfigHandler


from Utils.CommandLine import get_options, prepare_logging

import pandas as pd
import time
from datetime import datetime, timedelta
import json
import numpy as np
import sys, os

import base64

#import matplotlib.pyplot as plt
#import matplotlib.image as mpImg
import io
#from PIL import Image as pilImg
import pytz

#from Utils.ParseMessage import buildMessage

#import copy
import uuid

from copy import deepcopy




class KafkaEventHandler():
    
    def __init__(self, options):

        self.consumer = None
        self.reportStates = {}

        
        self.options = options
        self.cfg = ConfigHandler(options) 
        
        options_str = ['%20s: %s' % ('--' + key, value) for key, value in options.__dict__.items()]
        
        
        self.log = prepare_logging(self.options)
        
        self.log.info('Options:\n%s' % '\n'.join(options_str))
        self.error = False
        
        # just in case we are printing dataframes...
        pd.set_option('display.max_columns', None)
        pd.set_option('display.max_rows', None)
        pd.set_option('expand_frame_repr', False)
        
        print('printOptions = %s' % np.get_printoptions())
        
        self.log.info(self.options.cfg)
        aggregatorConfig = self.cfg.get_config_data(None,self.options.cfg)
        
        if not isinstance(aggregatorConfig, pd.DataFrame):
            self.log.warning('config file not found')
            exit(1)
        else:
            for  key, value in self.cfg.myDict.items():
                newValue = self.cfg.get_config_field(aggregatorConfig,key,first=False, wholestring=True)
                if newValue != []:
                    self.cfg.myDict[key] = newValue
                else:
                    self.error = True
                    break
            if self.error:
                self.log.warning('config parameter %s missing' % (key))
                exit(1)
            
            else:
                
                self.distributorName = self.options.name
    
                self.notes = self.cfg.myDict[self.cfg.notes][0] 
                
                self.proxyDict = { 
                                  "http"  : self.cfg.myDict[self.cfg.http_proxy][0],
                                  }
    
                self.headersDict = {
                                "content-type": self.cfg.myDict[self.cfg.content_type][0],
                                }
                
                self.restTimeout = int(self.cfg.myDict[self.cfg.restTimeout][0])
                 
                
                self.printout=True
                #self.printout=False
            
            
                self.highPriorityService = Post("highPriorityEvent", self.cfg.myDict[self.cfg.highPriority_url][0], 
                                                     self.headersDict,
                                                     self.restTimeout,  
                                                     self.proxyDict,
                                                     self.printout
                                                     )

                self.mediumPriorityService = Post("mediumPriorityEvent", self.cfg.myDict[self.cfg.mediumPriority_url][0], 
                                                     self.headersDict,
                                                     self.restTimeout,  
                                                     self.proxyDict,
                                                     self.printout
                                                     )
                                    
                self.lowPriorityService = Post("lowPriorityEvent", self.cfg.myDict[self.cfg.lowPriority_url][0], 
                                                     self.headersDict,
                                                     self.restTimeout,  
                                                     self.proxyDict,
                                                     self.printout
                                                     )

                self.highPriorityExpressService = Post("highPriorityExpressEvent", self.cfg.myDict[self.cfg.highPriorityExpress_url][0], 
                                                     self.headersDict,
                                                     self.restTimeout,  
                                                     self.proxyDict,
                                                     self.printout
                                                     )

                self.mediumPriorityExpressService = Post("mediumPriorityExpressEvent", self.cfg.myDict[self.cfg.mediumPriorityExpress_url][0], 
                                                     self.headersDict,
                                                     self.restTimeout,  
                                                     self.proxyDict,
                                                     self.printout
                                                     )
                                    
                self.lowPriorityExpressService = Post("lowPriorityExpressEvent", self.cfg.myDict[self.cfg.lowPriorityExpress_url][0], 
                                                     self.headersDict,
                                                     self.restTimeout,  
                                                     self.proxyDict,
                                                     self.printout
                                                     )
  
                
                self.reset = Post("reset4distributor", self.cfg.myDict[self.cfg.reset_url][0], 
                                                     self.headersDict,
                                                     self.restTimeout,  
                                                     self.proxyDict,
                                                     self.printout
                                                     )

                try:
                    self.consumer = KafkaConsumer(
                                                  bootstrap_servers=self.cfg.myDict[self.cfg.cServers],
                                                  client_id=self.cfg.myDict[self.cfg.cClient_id][0],
                                                  group_id=self.cfg.myDict[self.cfg.cGroup_id][0],
                                                  auto_offset_reset=self.cfg.myDict[self.cfg.cAuto_offset_reset][0],
                                                  enable_auto_commit=True if self.cfg.myDict[self.cfg.cEnable_auto_commit][0] =='True' else False,
                                                  )

                    self.consumer.subscribe(self.cfg.myDict[self.cfg.cTopics])
                    
                
                except Exception as ex:
                    self.log.warning('AggregatorService.py --> connection to Kafka unsuccessful')
#                    error = True
                    retval = None
                    return(retval)

                self.notes = self.cfg.myDict[self.cfg.notes][0]

        
        self.log.info('good config file')
        
        self.configTimer = None
        self.timerExpired = False
        
        self.headersDict = None
        self.proxyDict = None
        self.restTimeout = None
        
        self.maintenanceActive = False
        self.uuid = None
        self.silenceUntil    = 'silenceUntil'
        
        
    def aggregator(self):

        self.log.info("listening for Kafka events")     
        self.log.info("sleeping for 60s")  
        time.sleep(60)   
                  
        for cMessage in self.consumer:
            self.log.debug(cMessage)
            # print(cMessage)
            # print(cMessage.topic)
            # print(cMessage.timestamp)
            # print(cMessage.offset)
            # print(cMessage.value)
            myInnerDict = {}
            method = 'undefined' 
            receivedTimestamp = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())
            if cMessage.topic=='ResetEvent':
                self.log.info('\n\n\n***********************\nReset-Event Handling\n***********************\n')
                
                response = self.reset.send('reset the Distributor engine')
                if response == None:
                    self.log.info("problem when posting reset to the Distributor --> no response received")
                
                self.maintenanceActive = False 
                               
                self.log.info('AggregatorService processed ResetEvent')
                print('AggregatorService processed ResetEvent') 
            
            elif cMessage.topic=='StartMaintenance':
                self.log.info("Start of Maintenance Period")
                print('Start of Maintenance Period') 
                self.maintenanceActive = True
            
            elif cMessage.topic=='EndMaintenance':
                self.log.info("End of Maintenance Period")
                print('End of Maintenance Period') 
                self.maintenanceActive = False                 
                    
            elif cMessage.topic=='nadEvent4SIEA':      
            #elif cMessage.topic=='nadEvent':               
                #self.thisTime = time.localtime()
                self.thisTime = time.time()
                nad_alert_dict = {}
                
                try:
                    #check message
                    nad_alert_dict = json.loads(cMessage.value)
                    nad_alert_dict['type']   = 'Component Anomaly Detection'
                    nad_alert_dict['source'] = 'NAD Event'
                    
                except Exception as ex:
                    self.log.warning('nadEvent4SIEA:  format error in Kafka message value')
                    nad_alert_dict = {}
                              
                self.log.info('\n\n\n***********************\nNAD Alert Handling\n***********************\n')
   
                if 'timestamp' and 'severity' and 'value' and 'subject' and 'supplementary-details' in nad_alert_dict:
                    self.log.info('nadEvent4SIEA received: %s' % nad_alert_dict)
                    
                    nad_alert_dict['supplementary-details']['detectionTimeStamp'] = nad_alert_dict['timestamp']
                    nad_alert_dict['timestamp'] = receivedTimestamp
                    
                    alertStatsHandle   = 'nad_%s_statistics' % (nad_alert_dict['subject']) 
                    alertExpressStatsHandle   = 'nad_%s_express_statistics' % (nad_alert_dict['subject']) 
                    #alertStatsDetails  = 'nad_%s_statistics_%s' % (nad_alert_dict['subject'], nad_alert_dict['severity']) 
                    alertStatsDetails  = '%s' % (nad_alert_dict['severity']) 
                    #alertStatsHandle   = 'nad_robot_statistics'
                    #alertStatsDetails  = 'nad_robot_statistics_red'
 
                    nad_alert_dict_express = deepcopy(nad_alert_dict) 
                    
                    if alertStatsHandle in self.reportStates:
                        if alertStatsDetails in self.reportStates[alertStatsHandle]:
                            self.reportStates[alertStatsHandle][alertStatsDetails] = self.reportStates[alertStatsHandle][alertStatsDetails] + 1
                        else:
                            self.reportStates[alertStatsHandle][alertStatsDetails] = 1
                    else:
                        self.reportStates[alertStatsHandle] = {}
                        self.reportStates[alertStatsHandle][alertStatsDetails] = 1    
                    
                    if alertExpressStatsHandle in self.reportStates:
                        if alertStatsDetails in self.reportStates[alertExpressStatsHandle]:
                            self.reportStates[alertExpressStatsHandle][alertStatsDetails] = self.reportStates[alertExpressStatsHandle][alertStatsDetails] + 1
                        else:
                            self.reportStates[alertExpressStatsHandle][alertStatsDetails] = 1
                    else:
                        self.reportStates[alertExpressStatsHandle] = {}
                        self.reportStates[alertExpressStatsHandle][alertStatsDetails] = 1      
                                            
                        
                    # report event to distributor
                    if self.maintenanceActive:
                        self.log.info('Maintenance Period is still active.  Not sending processed events to the Distributor')
                    else:
                        ##################
                        self.uuid = str(uuid.uuid4() )
                        ##################
                        # Express handling
                        ##################
                        if alertExpressStatsHandle in self.reportStates and self.silenceUntil in self.reportStates[alertExpressStatsHandle] and self.reportStates[alertExpressStatsHandle][self.silenceUntil] > self.thisTime:
                            self.log.info('still enforcing silence period for %s' % alertExpressStatsHandle)
                        else:  
                            #self.uuid = str(uuid.uuid4() )
                            nad_alert_dict_express[alertExpressStatsHandle] = deepcopy(self.reportStates[alertExpressStatsHandle])
                            
                            if self.silenceUntil in nad_alert_dict_express[alertExpressStatsHandle]:
                                # keep aggregated report simple
                                del nad_alert_dict_express[alertExpressStatsHandle][self.silenceUntil]
    
                            response = self.mediumPriorityExpressService.send({'topic': 'nadAnomalyExpressReport', 'attachments': nad_alert_dict_express, 'aggregatorTaskId': self.uuid, 'aggregatorTS': self.thisTime})                             
                           
                            # in order to suppress repetitions...
                            if 'the SIEA cannot take over' in response.text:
                                self.log.warning('nadAnomalyExpressReport: %s' % response.text)
                                self.reportStates[alertExpressStatsHandle][self.silenceUntil] = self.thisTime + 30
                            else:
                                # all went well...                      
                                self.log.info('nadAnomalyExpressReport: forwarded express report successfully to the Distributor')
                                for key in self.reportStates[alertExpressStatsHandle]:
                                    if key != self.silenceUntil:
                                        self.reportStates[alertExpressStatsHandle][key] = 0

                                self.reportStates[alertExpressStatsHandle][self.silenceUntil] = self.thisTime + 600
                        #################
                        # normal handling
                        #################
                        # disabled
                        #continue
                        # disabled
                        if alertStatsHandle in self.reportStates and self.silenceUntil in self.reportStates[alertStatsHandle] and self.reportStates[alertStatsHandle][self.silenceUntil] > self.thisTime:
                            self.log.info('still enforcing silence period for %s' % alertStatsHandle)
                        else:  
                            #self.uuid = str(uuid.uuid4() )
                            nad_alert_dict[alertStatsHandle] = deepcopy(self.reportStates[alertStatsHandle])
                        
                            if self.silenceUntil in nad_alert_dict[alertStatsHandle]:
                                # keep aggregated report simple
                                del nad_alert_dict[alertStatsHandle][self.silenceUntil]
                        
                            response = self.mediumPriorityService.send({'topic': 'nadAnomalyReport', 'attachments': nad_alert_dict, 'aggregatorTaskId': self.uuid, 'aggregatorTS': self.thisTime})                                                   
                            # in order to suppress repetitions...
                            if 'the SIEA cannot take over' in response.text:
                                self.log.warning('nadAnomalyReport: %s' % response.text)
                                self.reportStates[alertStatsHandle][self.silenceUntil] = self.thisTime + 30
                            else:
                                # all went well...
                                self.log.info('nadAnomalyReport: forwarded successfully to the Distributor')
                                for key in self.reportStates[alertStatsHandle]:
                                    if key != self.silenceUntil:
                                        self.reportStates[alertStatsHandle][key] = 0
                        
                                self.reportStates[alertStatsHandle][self.silenceUntil] = self.thisTime + 600                               
                else:
                    self.log.info('missing attributes in nadEvent4SIEA: %s' % (cMessage.value)) 

 
            elif cMessage.topic=='nadObservation4SIEA':  
                # no silence period !                  
                #self.thisTime = time.localtime()
                self.thisTime = time.time()
                nad_observation_dict = {}
                
                try:
                    #check message
                    nad_observation_dict = json.loads(cMessage.value)
                    nad_observation_dict['type'] = 'Component Anomaly Detection'
                    nad_observation_dict['source'] = 'NAD Longterm Observation Event'
                    
                except Exception as ex:
                    self.log.warning('nadObservation4SIEA:  format error in Kafka message value')
                    nad_observation_dict = {}
                
                self.log.info('\n\n\n***********************\nNAD Observation Handling\n***********************\n')
   
                if 'timestamp' and 'severity' and 'subject' and 'supplementary-details' in nad_observation_dict:
                    self.log.info('nadObservation4SIEA received: %s' % nad_observation_dict)
                    
                    nad_observation_dict['supplementary-details']['detectionTimeStamp'] = nad_observation_dict['timestamp']
                    nad_observation_dict['timestamp'] = receivedTimestamp
                    
                    observationStatsHandle = 'nad_%s_observation' % (nad_observation_dict['subject']) 
                    observationExpressStatsHandle   = 'nad_%s_express_observation' % (nad_observation_dict['subject']) 
                    observationStatsDetails  = '%s' % (nad_observation_dict['severity']) 
                    
                    
                    ###
                    
                    nad_observation_dict_express = deepcopy(nad_observation_dict) 
                    
                    if observationStatsHandle in self.reportStates:
                        if observationStatsDetails in self.reportStates[observationStatsHandle]:
                            self.reportStates[observationStatsHandle][observationStatsDetails] = self.reportStates[observationStatsHandle][observationStatsDetails] + 1
                        else:
                            self.reportStates[observationStatsHandle][observationStatsDetails] = 1
                    else:
                        self.reportStates[observationStatsHandle] = {}
                        self.reportStates[observationStatsHandle][observationStatsDetails] = 1     
                        
                    if observationExpressStatsHandle in self.reportStates:
                        if observationStatsDetails in self.reportStates[observationExpressStatsHandle]:
                            self.reportStates[observationExpressStatsHandle][observationStatsDetails] = self.reportStates[observationExpressStatsHandle][observationStatsDetails] + 1
                        else:
                            self.reportStates[observationExpressStatsHandle][observationStatsDetails] = 1
                    else:
                        self.reportStates[observationExpressStatsHandle] = {} 
                        self.reportStates[observationExpressStatsHandle][observationStatsDetails] = 1                        
                        
                    # report event to distributor
                    if self.maintenanceActive:
                        self.log.info('Maintenance Period is still active.  Not sending processed events to the Distributor')
                    else:
                        ##################
                        self.uuid = str(uuid.uuid4() )
                        ##################
                        # Express handling
                        ##################
                        if observationExpressStatsHandle in self.reportStates and self.silenceUntil in self.reportStates[observationExpressStatsHandle] and self.reportStates[observationExpressStatsHandle][self.silenceUntil] > self.thisTime:
                            self.log.info('still enforcing silence period for %s' % observationExpressStatsHandle)
                        else:  
                            #self.uuid = str(uuid.uuid4() )
                            nad_observation_dict_express[observationExpressStatsHandle] = deepcopy(self.reportStates[observationExpressStatsHandle])
                            
                            if self.silenceUntil in nad_observation_dict_express[observationExpressStatsHandle]:
                                # keep aggregated report simple
                                del nad_observation_dict_express[observationExpressStatsHandle][self.silenceUntil]
    
                            response = self.highPriorityExpressService.send({'topic': 'nadObservationExpressReport', 'attachments': nad_observation_dict_express, 'aggregatorTaskId': self.uuid, 'aggregatorTS': self.thisTime})                             
                           
                            # in order to suppress repetitions...
                            if 'the SIEA cannot take over' in response.text:
                                self.log.warning('nadObservationExpressReport: %s' % response.text)
                                self.reportStates[observationExpressStatsHandle][self.silenceUntil] = self.thisTime + 30
                            else:
                                # all went well...                      
                                self.log.info('nadObservationExpressReport: forwarded express report successfully to the Distributor')
                                for key in self.reportStates[observationExpressStatsHandle]:
                                    if key != self.silenceUntil:
                                        self.reportStates[observationExpressStatsHandle][key] = 0

                                #self.reportStates[observationExpressStatsHandle][self.silenceUntil] = self.thisTime + 10
                        #################
                        # normal handling
                        #################
                        # disabled
                        #continue
                        # disabled
                        if observationStatsHandle in self.reportStates and self.silenceUntil in self.reportStates[observationStatsHandle] and self.reportStates[observationStatsHandle][self.silenceUntil] > self.thisTime:
                            self.log.info('still enforcing silence period for %s' % observationStatsHandle)
                        else:  
                            #self.uuid = str(uuid.uuid4() )
                            nad_observation_dict[observationStatsHandle] = deepcopy(self.reportStates[observationStatsHandle])
                        
                            if self.silenceUntil in nad_observation_dict[observationStatsHandle]:
                                # keep aggregated report simple
                                del nad_observation_dict[observationStatsHandle][self.silenceUntil]
                        
                            response = self.highPriorityService.send({'topic': 'nadObservationReport', 'attachments': nad_observation_dict, 'aggregatorTaskId': self.uuid, 'aggregatorTS': self.thisTime})                                                   
                            # in order to suppress repetitions...
                            if 'the SIEA cannot take over' in response.text:
                                self.log.warning('nadObservationReport: %s' % response.text)
                                self.reportStates[observationStatsHandle][self.silenceUntil] = self.thisTime + 30
                            else:
                                # all went well...
                                self.log.info('nadObservationReport: forwarded successfully to the Distributor')
                                for key in self.reportStates[observationStatsHandle]:
                                    if key != self.silenceUntil:
                                        self.reportStates[observationStatsHandle][key] = 0
                        
                                #self.reportStates[alertStatsHandle][self.silenceUntil] = self.thisTime + 10                               
                else:
                    self.log.info('missing attributes in nadObservation4SIEA: %s' % (cMessage.value))  
                    
                    
            elif cMessage.topic=='nadRawObservation4SIEA':  
                # no silence period !                  
                #self.thisTime = time.localtime()
                self.thisTime = time.time()
                nad_observation_dict = {}
                
                try:
                    #check message
                    nad_observation_dict = json.loads(cMessage.value)
                    nad_observation_dict['type'] = 'Component Anomaly Detection'
                    nad_observation_dict['source'] = 'NAD Longterm Raw Observation Event'
                    
                except Exception as ex:
                    self.log.warning('nadRawObservation4SIEA:  format error in Kafka message value')
                    nad_observation_dict = {}
                
                self.log.info('\n\n\n***********************\nNAD Raw Observation Handling\n***********************\n')
   
                if 'timestamp' and 'severity' and 'subject' and 'supplementary-details' in nad_observation_dict:
                    self.log.info('nadRawObservation4SIEA received: %s' % nad_observation_dict)
                    
                    nad_observation_dict['supplementary-details']['detectionTimeStamp'] = nad_observation_dict['timestamp']
                    nad_observation_dict['timestamp'] = receivedTimestamp
                    
                    observationStatsHandle = 'nad_%s_raw_observation' % (nad_observation_dict['subject']) 
                    observationExpressStatsHandle   = 'nad_%s_express_raw_observation' % (nad_observation_dict['subject']) 
                    observationStatsDetails  = '%s' % (nad_observation_dict['severity']) 
                    
                    
                    ###
                    
                    nad_observation_dict_express = deepcopy(nad_observation_dict) 
                    
                    if observationStatsHandle in self.reportStates:
                        if observationStatsDetails in self.reportStates[observationStatsHandle]:
                            self.reportStates[observationStatsHandle][observationStatsDetails] = self.reportStates[observationStatsHandle][observationStatsDetails] + 1
                        else:
                            self.reportStates[observationStatsHandle][observationStatsDetails] = 1
                    else:
                        self.reportStates[observationStatsHandle] = {}
                        self.reportStates[observationStatsHandle][observationStatsDetails] = 1     
                        
                    if observationExpressStatsHandle in self.reportStates:
                        if observationStatsDetails in self.reportStates[observationExpressStatsHandle]:
                            self.reportStates[observationExpressStatsHandle][observationStatsDetails] = self.reportStates[observationExpressStatsHandle][observationStatsDetails] + 1
                        else:
                            self.reportStates[observationExpressStatsHandle][observationStatsDetails] = 1
                    else:
                        self.reportStates[observationExpressStatsHandle] = {} 
                        self.reportStates[observationExpressStatsHandle][observationStatsDetails] = 1                        
                        
                    # report event to distributor
                    if self.maintenanceActive:
                        self.log.info('Maintenance Period is still active.  Not sending processed events to the Distributor')
                    else:
                        ##################
                        self.uuid = str(uuid.uuid4() )
                        ##################
                        # Express handling
                        ##################
                        if observationExpressStatsHandle in self.reportStates and self.silenceUntil in self.reportStates[observationExpressStatsHandle] and self.reportStates[observationExpressStatsHandle][self.silenceUntil] > self.thisTime:
                            self.log.info('still enforcing silence period for %s' % observationExpressStatsHandle)
                        else:  
                            #self.uuid = str(uuid.uuid4() )
                            nad_observation_dict_express[observationExpressStatsHandle] = deepcopy(self.reportStates[observationExpressStatsHandle])
                            
                            if self.silenceUntil in nad_observation_dict_express[observationExpressStatsHandle]:
                                # keep aggregated report simple
                                del nad_observation_dict_express[observationExpressStatsHandle][self.silenceUntil]
    
                            response = self.highPriorityExpressService.send({'topic': 'nadRawObservationExpressReport', 'attachments': nad_observation_dict_express, 'aggregatorTaskId': self.uuid, 'aggregatorTS': self.thisTime})                             
                           
                            # in order to suppress repetitions...
                            if 'the SIEA cannot take over' in response.text:
                                self.log.warning('nadRawObservationExpressReport: %s' % response.text)
                                self.reportStates[observationExpressStatsHandle][self.silenceUntil] = self.thisTime + 30
                            else:
                                # all went well...                      
                                self.log.info('nadRawObservationExpressReport: forwarded express report successfully to the Distributor')
                                for key in self.reportStates[observationExpressStatsHandle]:
                                    if key != self.silenceUntil:
                                        self.reportStates[observationExpressStatsHandle][key] = 0

                                #self.reportStates[observationExpressStatsHandle][self.silenceUntil] = self.thisTime + 10
                        #################
                        # normal handling
                        #################
                        # disabled
                        #continue
                        # disabled
                        if observationStatsHandle in self.reportStates and self.silenceUntil in self.reportStates[observationStatsHandle] and self.reportStates[observationStatsHandle][self.silenceUntil] > self.thisTime:
                            self.log.info('still enforcing silence period for %s' % observationStatsHandle)
                        else:  
                            #self.uuid = str(uuid.uuid4() )
                            nad_observation_dict[observationStatsHandle] = deepcopy(self.reportStates[observationStatsHandle])
                        
                            if self.silenceUntil in nad_observation_dict[observationStatsHandle]:
                                # keep aggregated report simple
                                del nad_observation_dict[observationStatsHandle][self.silenceUntil]
                        
                            response = self.highPriorityService.send({'topic': 'nadRawObservationReport', 'attachments': nad_observation_dict, 'aggregatorTaskId': self.uuid, 'aggregatorTS': self.thisTime})                                                   
                            # in order to suppress repetitions...
                            if 'the SIEA cannot take over' in response.text:
                                self.log.warning('nadRawObservationReport: %s' % response.text)
                                self.reportStates[observationStatsHandle][self.silenceUntil] = self.thisTime + 30
                            else:
                                # all went well...
                                self.log.info('nadRawObservationReport: forwarded successfully to the Distributor')
                                for key in self.reportStates[observationStatsHandle]:
                                    if key != self.silenceUntil:
                                        self.reportStates[observationStatsHandle][key] = 0
                        
                                #self.reportStates[alertStatsHandle][self.silenceUntil] = self.thisTime + 10                               
                else:
                    self.log.info('missing attributes in nadRawObservation4SIEA: %s' % (cMessage.value))             


            elif cMessage.topic=='nadErrorObservation4SIEA':  
                # no silence period !                  
                #self.thisTime = time.localtime()
                self.thisTime = time.time()
                nad_observation_dict = {}
                
                try:
                    #check message
                    nad_observation_dict = json.loads(cMessage.value)
                    nad_observation_dict['type'] = 'Component Anomaly Detection'
                    nad_observation_dict['source'] = 'NAD Longterm Error Observation Event'
                    
                except Exception as ex:
                    self.log.warning('nadErrorObservation4SIEA:  format error in Kafka message value')
                    nad_observation_dict = {}
                
                self.log.info('\n\n\n***********************\nNAD Error Observation Handling\n***********************\n')
   
                if 'timestamp' and 'severity' and 'subject' and 'supplementary-details' in nad_observation_dict:
                    self.log.info('nadErrorObservation4SIEA received: %s' % nad_observation_dict)
                    
                    nad_observation_dict['supplementary-details']['detectionTimeStamp'] = nad_observation_dict['timestamp']
                    nad_observation_dict['timestamp'] = receivedTimestamp
                    
                    observationStatsHandle = 'nad_%s_error_observation' % (nad_observation_dict['subject']) 
                    observationExpressStatsHandle   = 'nad_%s_express_error_observation' % (nad_observation_dict['subject']) 
                    observationStatsDetails  = '%s' % (nad_observation_dict['severity']) 
                    
                    
                    ###
                    
                    nad_observation_dict_express = deepcopy(nad_observation_dict) 
                    
                    if observationStatsHandle in self.reportStates:
                        if observationStatsDetails in self.reportStates[observationStatsHandle]:
                            self.reportStates[observationStatsHandle][observationStatsDetails] = self.reportStates[observationStatsHandle][observationStatsDetails] + 1
                        else:
                            self.reportStates[observationStatsHandle][observationStatsDetails] = 1
                    else:
                        self.reportStates[observationStatsHandle] = {}
                        self.reportStates[observationStatsHandle][observationStatsDetails] = 1     
                        
                    if observationExpressStatsHandle in self.reportStates:
                        if observationStatsDetails in self.reportStates[observationExpressStatsHandle]:
                            self.reportStates[observationExpressStatsHandle][observationStatsDetails] = self.reportStates[observationExpressStatsHandle][observationStatsDetails] + 1
                        else:
                            self.reportStates[observationExpressStatsHandle][observationStatsDetails] = 1
                    else:
                        self.reportStates[observationExpressStatsHandle] = {} 
                        self.reportStates[observationExpressStatsHandle][observationStatsDetails] = 1                        
                        
                    # report event to distributor
                    if self.maintenanceActive:
                        self.log.info('Maintenance Period is still active.  Not sending processed events to the Distributor')
                    else:
                        ##################
                        self.uuid = str(uuid.uuid4() )
                        ##################
                        # Express handling
                        ##################
                        if observationExpressStatsHandle in self.reportStates and self.silenceUntil in self.reportStates[observationExpressStatsHandle] and self.reportStates[observationExpressStatsHandle][self.silenceUntil] > self.thisTime:
                            self.log.info('still enforcing silence period for %s' % observationExpressStatsHandle)
                        else:  
                            #self.uuid = str(uuid.uuid4() )
                            nad_observation_dict_express[observationExpressStatsHandle] = deepcopy(self.reportStates[observationExpressStatsHandle])
                            
                            if self.silenceUntil in nad_observation_dict_express[observationExpressStatsHandle]:
                                # keep aggregated report simple
                                del nad_observation_dict_express[observationExpressStatsHandle][self.silenceUntil]
    
                            response = self.highPriorityExpressService.send({'topic': 'nadErrorObservationExpressReport', 'attachments': nad_observation_dict_express, 'aggregatorTaskId': self.uuid, 'aggregatorTS': self.thisTime})                             
                           
                            # in order to suppress repetitions...
                            if 'the SIEA cannot take over' in response.text:
                                self.log.warning('nadErrorObservationExpressReport: %s' % response.text)
                                self.reportStates[observationExpressStatsHandle][self.silenceUntil] = self.thisTime + 30
                            else:
                                # all went well...                      
                                self.log.info('nadErrorObservationExpressReport: forwarded express report successfully to the Distributor')
                                for key in self.reportStates[observationExpressStatsHandle]:
                                    if key != self.silenceUntil:
                                        self.reportStates[observationExpressStatsHandle][key] = 0

                                #self.reportStates[observationExpressStatsHandle][self.silenceUntil] = self.thisTime + 10
                        #################
                        # normal handling
                        #################
                        # disabled
                        #continue
                        # disabled
                        if observationStatsHandle in self.reportStates and self.silenceUntil in self.reportStates[observationStatsHandle] and self.reportStates[observationStatsHandle][self.silenceUntil] > self.thisTime:
                            self.log.info('still enforcing silence period for %s' % observationStatsHandle)
                        else:  
                            #self.uuid = str(uuid.uuid4() )
                            nad_observation_dict[observationStatsHandle] = deepcopy(self.reportStates[observationStatsHandle])
                        
                            if self.silenceUntil in nad_observation_dict[observationStatsHandle]:
                                # keep aggregated report simple
                                del nad_observation_dict[observationStatsHandle][self.silenceUntil]
                        
                            response = self.highPriorityService.send({'topic': 'nadErrorObservationReport', 'attachments': nad_observation_dict, 'aggregatorTaskId': self.uuid, 'aggregatorTS': self.thisTime})                                                   
                            # in order to suppress repetitions...
                            if 'the SIEA cannot take over' in response.text:
                                self.log.warning('nadErrorObservationReport: %s' % response.text)
                                self.reportStates[observationStatsHandle][self.silenceUntil] = self.thisTime + 30
                            else:
                                # all went well...
                                self.log.info('nadErrorObservationReport: forwarded successfully to the Distributor')
                                for key in self.reportStates[observationStatsHandle]:
                                    if key != self.silenceUntil:
                                        self.reportStates[observationStatsHandle][key] = 0
                        
                                #self.reportStates[alertStatsHandle][self.silenceUntil] = self.thisTime + 10                               
                else:
                    self.log.info('missing attributes in nadErrorObservation4SIEA: %s' % (cMessage.value))    


            elif cMessage.topic=='radEvent4SIEA':                    
                #self.thisTime = time.localtime()
                self.thisTime = time.time()
                rad_alert_dict = {}
                
                try:
                    #check message
                    rad_alert_dict = json.loads(cMessage.value)
                    rad_alert_dict['type']   = 'Component Anomaly Detection'
                    rad_alert_dict['source'] = 'RAD Observation Event'
                    
                except Exception as ex:
                    self.log.warning('radEvent4SIEA:  format error in Kafka message value')
                    rad_alert_dict = {}
                    
                   
                
                self.log.info('\n\n\n***********************\nRAD Observation Handling\n***********************\n')
   
                if 'timestamp' and 'severity' and 'value' and 'subject' and 'supplementary-details' in rad_alert_dict:
                #if True:
                    self.log.info('radEvent4SIEA received: %s' % rad_alert_dict)
                    
                    rad_alert_dict['supplementary-details']['detectionTimeStamp'] = rad_alert_dict['timestamp']
                    rad_alert_dict['timestamp'] = receivedTimestamp
                    
                    alertStatsHandle   = 'rad_%s_statistics' % (rad_alert_dict['subject']) 
                    alertExpressStatsHandle   = 'rad_%s_express_statistics' % (rad_alert_dict['subject']) 
                    alertStatsDetails  = '%s' % (rad_alert_dict['severity']) 
 
                    rad_alert_dict_express = deepcopy(rad_alert_dict) 
                    
                    if alertStatsHandle in self.reportStates:
                        if alertStatsDetails in self.reportStates[alertStatsHandle]:
                            self.reportStates[alertStatsHandle][alertStatsDetails] = self.reportStates[alertStatsHandle][alertStatsDetails] + 1
                        else:
                            self.reportStates[alertStatsHandle][alertStatsDetails] = 1
                    else:
                        self.reportStates[alertStatsHandle] = {}
                        self.reportStates[alertStatsHandle][alertStatsDetails] = 1     
                        
                    if alertExpressStatsHandle in self.reportStates:
                        if alertStatsDetails in self.reportStates[alertExpressStatsHandle]:
                            self.reportStates[alertExpressStatsHandle][alertStatsDetails] = self.reportStates[alertExpressStatsHandle][alertStatsDetails] + 1
                        else:
                            self.reportStates[alertExpressStatsHandle][alertStatsDetails] = 1
                    else:
                        self.reportStates[alertExpressStatsHandle] = {} 
                        self.reportStates[alertExpressStatsHandle][alertStatsDetails] = 1                        
                        
                    # report event to distributor
                    if self.maintenanceActive:
                        self.log.info('Maintenance Period is still active.  Not sending processed events to the Distributor')
                    else:
                        ##################
                        self.uuid = str(uuid.uuid4() )
                        ##################
                        # Express handling
                        ##################
                        if alertExpressStatsHandle in self.reportStates and self.silenceUntil in self.reportStates[alertExpressStatsHandle] and self.reportStates[alertExpressStatsHandle][self.silenceUntil] > self.thisTime:
                            self.log.info('still enforcing silence period for %s' % alertExpressStatsHandle)
                        else:  
                            #self.uuid = str(uuid.uuid4() )
                            rad_alert_dict_express[alertExpressStatsHandle] = deepcopy(self.reportStates[alertExpressStatsHandle])
                            
                            if self.silenceUntil in rad_alert_dict_express[alertExpressStatsHandle]:
                                # keep aggregated report simple
                                del rad_alert_dict_express[alertExpressStatsHandle][self.silenceUntil]
    
                            response = self.highPriorityExpressService.send({'topic': 'radObservationAnomalyExpressReport', 'attachments': rad_alert_dict_express, 'aggregatorTaskId': self.uuid, 'aggregatorTS': self.thisTime})                             
                           
                            # in order to suppress repetitions...
                            if 'the SIEA cannot take over' in response.text:
                                self.log.warning('radAnomalyExpressReport: %s' % response.text)
                                self.reportStates[alertExpressStatsHandle][self.silenceUntil] = self.thisTime + 30
                            else:
                                # all went well...                      
                                self.log.info('radAnomalyExpressReport: forwarded express report successfully to the Distributor')
                                for key in self.reportStates[alertExpressStatsHandle]:
                                    if key != self.silenceUntil:
                                        self.reportStates[alertExpressStatsHandle][key] = 0

                                #self.reportStates[alertExpressStatsHandle][self.silenceUntil] = self.thisTime + 10
                        #################
                        # normal handling
                        #################
                        # disabled
                        #continue
                        # disabled
                        if alertStatsHandle in self.reportStates and self.silenceUntil in self.reportStates[alertStatsHandle] and self.reportStates[alertStatsHandle][self.silenceUntil] > self.thisTime:
                            self.log.info('still enforcing silence period for %s' % alertStatsHandle)
                        else:  
                            #self.uuid = str(uuid.uuid4() )
                            rad_alert_dict[alertStatsHandle] = deepcopy(self.reportStates[alertStatsHandle])
                        
                            if self.silenceUntil in rad_alert_dict[alertStatsHandle]:
                                # keep aggregated report simple
                                del rad_alert_dict[alertStatsHandle][self.silenceUntil]
                        
                            response = self.highPriorityService.send({'topic': 'radObservationAnomalyReport', 'attachments': rad_alert_dict, 'aggregatorTaskId': self.uuid, 'aggregatorTS': self.thisTime})                                                   
                            # in order to suppress repetitions...
                            if 'the SIEA cannot take over' in response.text:
                                self.log.warning('radAnomalyReport: %s' % response.text)
                                self.reportStates[alertStatsHandle][self.silenceUntil] = self.thisTime + 30
                            else:
                                # all went well...
                                self.log.info('radAnomalyReport: forwarded successfully to the Distributor')
                                for key in self.reportStates[alertStatsHandle]:
                                    if key != self.silenceUntil:
                                        self.reportStates[alertStatsHandle][key] = 0
                        
                                #self.reportStates[alertStatsHandle][self.silenceUntil] = self.thisTime + 10                               
                else:
                    self.log.info('missing attributes in radEvent4SIEA: %s' % (cMessage.value)) 


            elif cMessage.topic=='atcNetEvent4SIEA':                   
                #self.thisTime = time.localtime()
                self.thisTime = time.time()
                atc_net_alert_dict = {}
                
                try:
                    #check message
                    atc_net_alert_dict = json.loads(cMessage.value)
                    atc_net_alert_dict['type']   = 'Network Anomaly Detection'
                    atc_net_alert_dict['source'] = 'ATC Network Event'
                    
                except Exception as ex:
                    self.log.warning('atcNetEvent4SIEA:  format error in Kafka message value')
                    atc_net_alert_dict = {}
                    
                   
                
                self.log.info('\n\n\n***********************\nATC Network Alert Handling\n***********************\n')
   
                if 'timestamp' and 'severity' and 'value' and 'supplementary-details' in atc_net_alert_dict:
                #if True:
                    self.log.info('atcNetEvent4SIEA received: %s' % atc_net_alert_dict)
                    
                    atc_net_alert_dict['supplementary-details']['detectionTimeStamp'] = atc_net_alert_dict['timestamp']
                    atc_net_alert_dict['timestamp'] = receivedTimestamp
                    
                    # there is no subject in atcNetEvent4SIEA
                    alertStatsHandle   = 'atc_net_statistics'
                    alertExpressStatsHandle   = 'atc_net_express_statistics' 
                    alertStatsDetails  = '%s' % (atc_net_alert_dict['severity']) 
 
                    atc_net_alert_dict_express = deepcopy(atc_net_alert_dict) 
                    
                    if alertStatsHandle in self.reportStates:
                        if alertStatsDetails in self.reportStates[alertStatsHandle]:
                            self.reportStates[alertStatsHandle][alertStatsDetails] = self.reportStates[alertStatsHandle][alertStatsDetails] + 1
                        else:
                            self.reportStates[alertStatsHandle][alertStatsDetails] = 1
                    else:
                        self.reportStates[alertStatsHandle] = {}
                        self.reportStates[alertStatsHandle][alertStatsDetails] = 1     
                        
                    if alertExpressStatsHandle in self.reportStates:
                        if alertStatsDetails in self.reportStates[alertExpressStatsHandle]:
                            self.reportStates[alertExpressStatsHandle][alertStatsDetails] = self.reportStates[alertExpressStatsHandle][alertStatsDetails] + 1
                        else:
                            self.reportStates[alertExpressStatsHandle][alertStatsDetails] = 1
                    else:
                        self.reportStates[alertExpressStatsHandle] = {} 
                        self.reportStates[alertExpressStatsHandle][alertStatsDetails] = 1                        
                        
                    # report event to distributor
                    if self.maintenanceActive:
                        self.log.info('Maintenance Period is still active.  Not sending processed events to the Distributor')
                    else:
                        ##################
                        self.uuid = str(uuid.uuid4() )
                        ##################
                        # Express handling
                        ##################
                        if alertExpressStatsHandle in self.reportStates and self.silenceUntil in self.reportStates[alertExpressStatsHandle] and self.reportStates[alertExpressStatsHandle][self.silenceUntil] > self.thisTime:
                            self.log.info('still enforcing silence period for %s' % alertExpressStatsHandle)
                        else:  
                            #self.uuid = str(uuid.uuid4() )
                            atc_net_alert_dict_express[alertExpressStatsHandle] = deepcopy(self.reportStates[alertExpressStatsHandle])
                            
                            if self.silenceUntil in atc_net_alert_dict_express[alertExpressStatsHandle]:
                                # keep aggregated report simple
                                del atc_net_alert_dict_express[alertExpressStatsHandle][self.silenceUntil]
    
                            response = self.mediumPriorityExpressService.send({'topic': 'atcNetAnomalyExpressReport', 'attachments': atc_net_alert_dict_express, 'aggregatorTaskId': self.uuid, 'aggregatorTS': self.thisTime})                             
                           
                            # in order to suppress repetitions...
                            if 'the SIEA cannot take over' in response.text:
                                self.log.warning('atcNetAnomalyExpressReport: %s' % response.text)
                                self.reportStates[alertExpressStatsHandle][self.silenceUntil] = self.thisTime + 30
                            else:
                                # all went well...                      
                                self.log.info('atcNetAnomalyExpressReport: forwarded express report successfully to the Distributor')
                                for key in self.reportStates[alertExpressStatsHandle]:
                                    if key != self.silenceUntil:
                                        self.reportStates[alertExpressStatsHandle][key] = 0

                                self.reportStates[alertExpressStatsHandle][self.silenceUntil] = self.thisTime + 600
                        #################
                        # normal handling
                        #################
                        # disabled
                        #continue
                        # disabled
                        if alertStatsHandle in self.reportStates and self.silenceUntil in self.reportStates[alertStatsHandle] and self.reportStates[alertStatsHandle][self.silenceUntil] > self.thisTime:
                            self.log.info('still enforcing silence period for %s' % alertStatsHandle)
                        else:  
                            #self.uuid = str(uuid.uuid4() )
                            atc_net_alert_dict[alertStatsHandle] = deepcopy(self.reportStates[alertStatsHandle])
                        
                            if self.silenceUntil in atc_net_alert_dict[alertStatsHandle]:
                                # keep aggregated report simple
                                del atc_net_alert_dict[alertStatsHandle][self.silenceUntil]
                        
                            response = self.mediumPriorityService.send({'topic': 'atcNetAnomalyReport', 'attachments': atc_net_alert_dict, 'aggregatorTaskId': self.uuid, 'aggregatorTS': self.thisTime})                                                   
                            # in order to suppress repetitions...
                            if 'the SIEA cannot take over' in response.text:
                                self.log.warning('atcNetAnomalyReport: %s' % response.text)
                                self.reportStates[alertStatsHandle][self.silenceUntil] = self.thisTime + 30
                            else:
                                # all went well...
                                self.log.info('atcNetAnomalyReport: forwarded successfully to the Distributor')
                                for key in self.reportStates[alertStatsHandle]:
                                    if key != self.silenceUntil:
                                        self.reportStates[alertStatsHandle][key] = 0
                        
                                self.reportStates[alertStatsHandle][self.silenceUntil] = self.thisTime + 600                              
                else:
                    self.log.info('missing attributes in atcNetEvent4SIEA: %s' % (cMessage.value))

            elif cMessage.topic == 'snortNetEvent4SIEA':
                # self.thisTime = time.localtime()
                self.thisTime = time.time()
                snort_net_alert_dict = {}

                try:
                    # check message
                    snort_net_alert_dict = json.loads(cMessage.value)
                    snort_net_alert_dict['type'] = 'Snort Network Signature Based Detection'
                    snort_net_alert_dict['source'] = 'SNORT Network Event'

                except Exception as ex:
                    self.log.warning('snortNetEvent4SIEA:  format error in Kafka message value')
                    snort_net_alert_dict = {}

                self.log.info('\n\n\n***********************\nSnort Network Alert Handling\n***********************\n')

                if 'timestamp' and 'severity' and 'value' and 'supplementary-details' in snort_net_alert_dict:
                    # if True:
                    self.log.info('snortNetEvent4SIEA received: %s' % snort_net_alert_dict)

                    snort_net_alert_dict['supplementary-details']['detectionTimeStamp'] = snort_net_alert_dict['timestamp']
                    snort_net_alert_dict['timestamp'] = receivedTimestamp

                    # snort now provides subject
                    alertStatsHandle = 'snort_net_statistics'
                    alertExpressStatsHandle = 'snort_net_express_statistics'
                    alertStatsDetails = '%s' % (snort_net_alert_dict['severity'])

                    snort_net_alert_dict_express = deepcopy(snort_net_alert_dict)

                    if alertStatsHandle in self.reportStates:
                        if alertStatsDetails in self.reportStates[alertStatsHandle]:
                            self.reportStates[alertStatsHandle][alertStatsDetails] = \
                            self.reportStates[alertStatsHandle][alertStatsDetails] + 1
                        else:
                            self.reportStates[alertStatsHandle][alertStatsDetails] = 1
                    else:
                        self.reportStates[alertStatsHandle] = {}
                        self.reportStates[alertStatsHandle][alertStatsDetails] = 1

                    if alertExpressStatsHandle in self.reportStates:
                        if alertStatsDetails in self.reportStates[alertExpressStatsHandle]:
                            self.reportStates[alertExpressStatsHandle][alertStatsDetails] = \
                            self.reportStates[alertExpressStatsHandle][alertStatsDetails] + 1
                        else:
                            self.reportStates[alertExpressStatsHandle][alertStatsDetails] = 1
                    else:
                        self.reportStates[alertExpressStatsHandle] = {}
                        self.reportStates[alertExpressStatsHandle][alertStatsDetails] = 1

                        # report event to distributor
                    if self.maintenanceActive:
                        self.log.info(
                            'Maintenance Period is still active.  Not sending processed events to the Distributor')
                    else:
                        ##################
                        self.uuid = str(uuid.uuid4())
                        ##################
                        # Express handling
                        ##################
                        if alertExpressStatsHandle in self.reportStates and self.silenceUntil in self.reportStates[
                            alertExpressStatsHandle] and self.reportStates[alertExpressStatsHandle][
                            self.silenceUntil] > self.thisTime:
                            self.log.info('still enforcing silence period for %s' % alertExpressStatsHandle)
                        else:
                            # self.uuid = str(uuid.uuid4() )
                            snort_net_alert_dict_express[alertExpressStatsHandle] = deepcopy(
                                self.reportStates[alertExpressStatsHandle])

                            if self.silenceUntil in snort_net_alert_dict_express[alertExpressStatsHandle]:
                                # keep aggregated report simple
                                del snort_net_alert_dict_express[alertExpressStatsHandle][self.silenceUntil]

                            response = self.mediumPriorityExpressService.send(
                                {'topic': 'snortNetAnomalyExpressReport', 'attachments': snort_net_alert_dict_express,
                                 'aggregatorTaskId': self.uuid, 'aggregatorTS': self.thisTime})

                            # in order to suppress repetitions...
                            if 'the SIEA cannot take over' in response.text:
                                self.log.warning('snortNetAnomalyExpressReport: %s' % response.text)
                                self.reportStates[alertExpressStatsHandle][self.silenceUntil] = self.thisTime + 30
                            else:
                                # all went well...
                                self.log.info(
                                    'snortNetAnomalyExpressReport: forwarded express report successfully to the Distributor')
                                for key in self.reportStates[alertExpressStatsHandle]:
                                    if key != self.silenceUntil:
                                        self.reportStates[alertExpressStatsHandle][key] = 0

                                self.reportStates[alertExpressStatsHandle][self.silenceUntil] = self.thisTime + 600
                        #################
                        # normal handling
                        #################
                        # disabled
                        # continue
                        # disabled
                        if alertStatsHandle in self.reportStates and self.silenceUntil in self.reportStates[
                            alertStatsHandle] and self.reportStates[alertStatsHandle][
                            self.silenceUntil] > self.thisTime:
                            self.log.info('still enforcing silence period for %s' % alertStatsHandle)
                        else:
                            # self.uuid = str(uuid.uuid4() )
                            snort_net_alert_dict[alertStatsHandle] = deepcopy(self.reportStates[alertStatsHandle])

                            if self.silenceUntil in snort_net_alert_dict[alertStatsHandle]:
                                # keep aggregated report simple
                                del snort_net_alert_dict[alertStatsHandle][self.silenceUntil]

                            response = self.mediumPriorityService.send(
                                {'topic': 'snortNetAnomalyReport', 'attachments': snort_net_alert_dict,
                                 'aggregatorTaskId': self.uuid, 'aggregatorTS': self.thisTime})
                            # in order to suppress repetitions...
                            if 'the SIEA cannot take over' in response.text:
                                self.log.warning('snortNetAnomalyReport: %s' % response.text)
                                self.reportStates[alertStatsHandle][self.silenceUntil] = self.thisTime + 30
                            else:
                                # all went well...
                                self.log.info('snortNetAnomalyReport: forwarded successfully to the Distributor')
                                for key in self.reportStates[alertStatsHandle]:
                                    if key != self.silenceUntil:
                                        self.reportStates[alertStatsHandle][key] = 0

                                self.reportStates[alertStatsHandle][self.silenceUntil] = self.thisTime + 600
                else:
                    self.log.info('missing attributes in snortNetEvent4SIEA: %s' % (cMessage.value))


                    
                    
            elif cMessage.topic=='i4riEvent4SIEA':  
                # no silence period !                  
                #self.thisTime = time.localtime()
                self.thisTime = time.time()
                i4ri_alert_dict = {}
                
                try:
                    #check message
                    i4ri_alert_dict = json.loads(cMessage.value)
                    i4ri_alert_dict['type']   = 'Component Anomaly Detection'
                    i4ri_alert_dict['source'] = 'I4RI Observation Event'
                    
                except Exception as ex:
                    self.log.warning('i4riEvent4SIEA:  format error in Kafka message value')
                    i4ri_alert_dict = {}
                
                self.log.info('\n\n\n***********************\nI4RI Observation Handling\n***********************\n')
   
                if 'timestamp' and 'severity' and 'subject' and 'supplementary-details' in i4ri_alert_dict:
                    self.log.info('i4riEvent4SIEA received: %s' % i4ri_alert_dict)
                    
                    i4ri_alert_dict['supplementary-details']['detectionTimeStamp'] = i4ri_alert_dict['timestamp']
                    i4ri_alert_dict['timestamp'] = receivedTimestamp
                    
                    alertStatsHandle   = 'i4ri_%s_statistics' % (i4ri_alert_dict['subject']) 
                    alertExpressStatsHandle   = 'i4ri_%s_express_statistics' % (i4ri_alert_dict['subject']) 
                    alertStatsDetails  = '%s' % (i4ri_alert_dict['severity']) 
 
                    i4ri_alert_dict_express = deepcopy(i4ri_alert_dict) 
                    
                    if alertStatsHandle in self.reportStates:
                        if alertStatsDetails in self.reportStates[alertStatsHandle]:
                            self.reportStates[alertStatsHandle][alertStatsDetails] = self.reportStates[alertStatsHandle][alertStatsDetails] + 1
                        else:
                            self.reportStates[alertStatsHandle][alertStatsDetails] = 1
                    else:
                        self.reportStates[alertStatsHandle] = {}
                        self.reportStates[alertStatsHandle][alertStatsDetails] = 1     
                        
                    if alertExpressStatsHandle in self.reportStates:
                        if alertStatsDetails in self.reportStates[alertExpressStatsHandle]:
                            self.reportStates[alertExpressStatsHandle][alertStatsDetails] = self.reportStates[alertExpressStatsHandle][alertStatsDetails] + 1
                        else:
                            self.reportStates[alertExpressStatsHandle][alertStatsDetails] = 1
                    else:
                        self.reportStates[alertExpressStatsHandle] = {} 
                        self.reportStates[alertExpressStatsHandle][alertStatsDetails] = 1                        
                        
                    # report event to distributor
                    if self.maintenanceActive:
                        self.log.info('Maintenance Period is still active.  Not sending processed events to the Distributor')
                    else:
                        ##################
                        self.uuid = str(uuid.uuid4() )
                        ##################
                        # Express handling
                        ##################
                        if alertExpressStatsHandle in self.reportStates and self.silenceUntil in self.reportStates[alertExpressStatsHandle] and self.reportStates[alertExpressStatsHandle][self.silenceUntil] > self.thisTime:
                            self.log.info('still enforcing silence period for %s' % alertExpressStatsHandle)
                        else:  
                            #self.uuid = str(uuid.uuid4() )
                            i4ri_alert_dict_express[alertExpressStatsHandle] = deepcopy(self.reportStates[alertExpressStatsHandle])
                            
                            if self.silenceUntil in i4ri_alert_dict_express[alertExpressStatsHandle]:
                                # keep aggregated report simple
                                del i4ri_alert_dict_express[alertExpressStatsHandle][self.silenceUntil]
    
                            response = self.highPriorityExpressService.send({'topic': 'i4riObservationAnomalyExpressReport', 'attachments': i4ri_alert_dict_express, 'aggregatorTaskId': self.uuid, 'aggregatorTS': self.thisTime})                             
                           
                            # in order to suppress repetitions...
                            if 'the SIEA cannot take over' in response.text:
                                self.log.warning('i4riAnomalyExpressReport: %s' % response.text)
                                self.reportStates[alertExpressStatsHandle][self.silenceUntil] = self.thisTime + 30
                            else:
                                # all went well...                      
                                self.log.info('i4riAnomalyExpressReport: forwarded express report successfully to the Distributor')
                                for key in self.reportStates[alertExpressStatsHandle]:
                                    if key != self.silenceUntil:
                                        self.reportStates[alertExpressStatsHandle][key] = 0

                                #self.reportStates[alertExpressStatsHandle][self.silenceUntil] = self.thisTime + 10
                        #################
                        # normal handling
                        #################
                        # disabled
                        #continue
                        # disabled
                        if alertStatsHandle in self.reportStates and self.silenceUntil in self.reportStates[alertStatsHandle] and self.reportStates[alertStatsHandle][self.silenceUntil] > self.thisTime:
                            self.log.info('still enforcing silence period for %s' % alertStatsHandle)
                        else:  
                            #self.uuid = str(uuid.uuid4() )
                            i4ri_alert_dict[alertStatsHandle] = deepcopy(self.reportStates[alertStatsHandle])
                        
                            if self.silenceUntil in i4ri_alert_dict[alertStatsHandle]:
                                # keep aggregated report simple
                                del i4ri_alert_dict[alertStatsHandle][self.silenceUntil]
                        
                            response = self.highPriorityService.send({'topic': 'i4riObservationAnomalyReport', 'attachments': i4ri_alert_dict, 'aggregatorTaskId': self.uuid, 'aggregatorTS': self.thisTime})                                                   
                            # in order to suppress repetitions...
                            if 'the SIEA cannot take over' in response.text:
                                self.log.warning('i4riAnomalyReport: %s' % response.text)
                                self.reportStates[alertStatsHandle][self.silenceUntil] = self.thisTime + 30
                            else:
                                # all went well...
                                self.log.info('i4riAnomalyReport: forwarded successfully to the Distributor')
                                for key in self.reportStates[alertStatsHandle]:
                                    if key != self.silenceUntil:
                                        self.reportStates[alertStatsHandle][key] = 0
                        
                                #self.reportStates[alertStatsHandle][self.silenceUntil] = self.thisTime + 10                               
                else:
                    self.log.info('missing attributes in i4riEvent4SIEA: %s' % (cMessage.value))  


            elif cMessage.topic=='engNetEvent4SIEA':    
            #elif cMessage.topic=='engNetworkAnomalyReports':                
                #self.thisTime = time.localtime()
                self.thisTime = time.time()
                eng_net_alert_dict = {}
                
                try:
                    #check message
                    eng_net_alert_dict = json.loads(cMessage.value)
                    eng_net_alert_dict['type']   = 'Network Anomaly Detection'
                    eng_net_alert_dict['source'] = 'ENG Network Event'
                    
                except Exception as ex:
                    self.log.warning('engNetEvent4SIEA:  format error in Kafka message value')
                    eng_net_alert_dict = {}
                    
                
                alertStatsHandle   = 'eng_net_statistics'
                alertExpressStatsHandle   = 'eng_net_express_statistics' 
                alertStatsDetails  = '%s' % (eng_net_alert_dict['severity'])    
                
                ##################################
                # BACON is sending too much alerts
                headerSent = False
                if alertExpressStatsHandle in self.reportStates and self.silenceUntil in self.reportStates[alertExpressStatsHandle] and self.reportStates[alertExpressStatsHandle][self.silenceUntil] > self.thisTime:
                    self.log.debug('\n\n\n***********************\nENG Network Alert Handling 1\n***********************\n')
                    headerSent = True
                else:
                    self.log.info('\n\n\n***********************\nENG Network Alert Handling 1\n***********************\n')
                    headerSent = True
                
                if not headerSent:    
                    if alertStatsHandle in self.reportStates and self.silenceUntil in self.reportStates[alertStatsHandle] and self.reportStates[alertStatsHandle][self.silenceUntil] > self.thisTime:    
                        self.log.debug('\n\n\n***********************\nENG Network Alert Handling 2\n***********************\n')
                    else:
                        self.log.info('\n\n\n***********************\nENG Network Alert Handling 2\n***********************\n')              
                ##################################
   
                if 'timestamp' and 'severity' and 'value' and 'supplementary-details' in eng_net_alert_dict:
                #if True:
                    #self.log.info('engNetEvent4SIEA received: %s' % eng_net_alert_dict)
                    self.log.debug('engNetEvent4SIEA received: %s' % eng_net_alert_dict)
                    
                    eng_net_alert_dict['supplementary-details']['detectionTimeStamp'] = eng_net_alert_dict['timestamp']
                    eng_net_alert_dict['timestamp'] = receivedTimestamp
                    
                    # there is no subject in engNetEvent4SIEA
                    # alertStatsHandle   = 'eng_net_statistics'
                    # alertExpressStatsHandle   = 'eng_net_express_statistics' 
                    # alertStatsDetails  = '%s' % (eng_net_alert_dict['severity']) 
 
                    eng_net_alert_dict_express = deepcopy(eng_net_alert_dict) 
                    
                    if alertStatsHandle in self.reportStates:
                        if alertStatsDetails in self.reportStates[alertStatsHandle]:
                            self.reportStates[alertStatsHandle][alertStatsDetails] = self.reportStates[alertStatsHandle][alertStatsDetails] + 1
                        else:
                            self.reportStates[alertStatsHandle][alertStatsDetails] = 1
                    else:
                        self.reportStates[alertStatsHandle] = {}
                        self.reportStates[alertStatsHandle][alertStatsDetails] = 1     
                        
                    if alertExpressStatsHandle in self.reportStates:
                        if alertStatsDetails in self.reportStates[alertExpressStatsHandle]:
                            self.reportStates[alertExpressStatsHandle][alertStatsDetails] = self.reportStates[alertExpressStatsHandle][alertStatsDetails] + 1
                        else:
                            self.reportStates[alertExpressStatsHandle][alertStatsDetails] = 1
                    else:
                        self.reportStates[alertExpressStatsHandle] = {} 
                        self.reportStates[alertExpressStatsHandle][alertStatsDetails] = 1                        
                        
                    # report event to distributor
                    if self.maintenanceActive:
                        self.log.info('Maintenance Period is still active.  Not sending processed events to the Distributor')
                    else:
                        ##################
                        self.uuid = str(uuid.uuid4() )
                        ##################
                        # Express handling
                        ##################
                        if alertExpressStatsHandle in self.reportStates and self.silenceUntil in self.reportStates[alertExpressStatsHandle] and self.reportStates[alertExpressStatsHandle][self.silenceUntil] > self.thisTime:
                            self.log.debug('still enforcing silence period for %s' % alertExpressStatsHandle)
                        else:  
                            #self.uuid = str(uuid.uuid4() )
                            eng_net_alert_dict_express[alertExpressStatsHandle] = deepcopy(self.reportStates[alertExpressStatsHandle])
                            
                            if self.silenceUntil in eng_net_alert_dict_express[alertExpressStatsHandle]:
                                # keep aggregated report simple
                                del eng_net_alert_dict_express[alertExpressStatsHandle][self.silenceUntil]
    
                            response = self.mediumPriorityExpressService.send({'topic': 'engNetAnomalyExpressReport', 'attachments': eng_net_alert_dict_express, 'aggregatorTaskId': self.uuid, 'aggregatorTS': self.thisTime})                             
                           
                            # in order to suppress repetitions...
                            if 'the SIEA cannot take over' in response.text:
                                self.log.warning('engNetAnomalyExpressReport: %s' % response.text)
                                self.reportStates[alertExpressStatsHandle][self.silenceUntil] = self.thisTime + 30
                            else:
                                # all went well...                      
                                self.log.info('engNetAnomalyExpressReport: forwarded express report successfully to the Distributor')
                                for key in self.reportStates[alertExpressStatsHandle]:
                                    if key != self.silenceUntil:
                                        self.reportStates[alertExpressStatsHandle][key] = 0

                                self.reportStates[alertExpressStatsHandle][self.silenceUntil] = self.thisTime + 600
                        #################
                        # normal handling
                        #################
                        # disabled
                        #continue
                        # disabled
                        if alertStatsHandle in self.reportStates and self.silenceUntil in self.reportStates[alertStatsHandle] and self.reportStates[alertStatsHandle][self.silenceUntil] > self.thisTime:
                            self.log.debug('still enforcing silence period for %s' % alertStatsHandle)
                        else:  
                            #self.uuid = str(uuid.uuid4() )
                            eng_net_alert_dict[alertStatsHandle] = deepcopy(self.reportStates[alertStatsHandle])
                        
                            if self.silenceUntil in eng_net_alert_dict[alertStatsHandle]:
                                # keep aggregated report simple
                                del eng_net_alert_dict[alertStatsHandle][self.silenceUntil]
                        
                            response = self.mediumPriorityService.send({'topic': 'engNetAnomalyReport', 'attachments': eng_net_alert_dict, 'aggregatorTaskId': self.uuid, 'aggregatorTS': self.thisTime})                                                   
                            # in order to suppress repetitions...
                            if 'the SIEA cannot take over' in response.text:
                                self.log.warning('engNetAnomalyReport: %s' % response.text)
                                self.reportStates[alertStatsHandle][self.silenceUntil] = self.thisTime + 30
                            else:
                                # all went well...
                                self.log.info('engNetAnomalyReport: forwarded successfully to the Distributor')
                                for key in self.reportStates[alertStatsHandle]:
                                    if key != self.silenceUntil:
                                        self.reportStates[alertStatsHandle][key] = 0
                        
                                self.reportStates[alertStatsHandle][self.silenceUntil] = self.thisTime + 600                              
                else:
                    self.log.info('missing attributes in engNetEvent4SIEA: %s' % (cMessage.value)) 


        
        self.log.warning('we should not be here!')
        return
    
                    