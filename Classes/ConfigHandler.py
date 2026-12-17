# Copyright 2026 Nokia
# Licensed under the BSD 3-Clause License.
# SPDX-License-Identifier: BSD-3-Clause

'''
@author: Joerg.Abendroth
@author: norbert.goetze
'''


import logging
import pandas as pd


'''
----------------
GET PROFILE DATA
----------------
reads controller config file and provides DataFrame with config data
----------------
'''

class ConfigHandler():
    
    def __init__(self, options):
        
        
        #self.otherHeaders            =   options.otherHeaders.split(',')
        # Timers
        self.configTimer             =   'configTimer'        

        self.notes                   =   'notes'
        
        #self.sieaName                =   'sieaName'
        
        #RESTful Interface
        self.highPriority_url        =   'highPriority_url'
        self.mediumPriority_url      =   'mediumPriority_url'
        self.lowPriority_url         =   'lowPriority_url'
        self.highPriorityExpress_url        =   'highPriorityExpress_url'
        self.mediumPriorityExpress_url      =   'mediumPriorityExpress_url'
        self.lowPriorityExpress_url         =   'lowPriorityExpress_url'

        self.reset_url               =   'reset_url'
  
        self.content_type            =   'content_type'
        self.http_proxy              =   'http_proxy'
        self.restTimeout             =   'restTimeout'
        
        #Kafka Consumer
        self.cTopics                 =   'cTopics'
        self.cServers                =   'cServers'
        self.cClient_id              =   'cClient_id'
        self.cAuto_offset_reset      =   'cAuto_offset_reset'
        self.cEnable_auto_commit     =   'cEnable_auto_commit'
        
        # self.windowSizeUser          =   'windowSizeUser'
        # self.windowSizeRole          =   'windowSizeRole'
        # self.windowSizeOrg           =   'windowSizeOrg'
        # # blocked access (ba)
        # self.baGroup                 =   'baGroup'
        # # granted access (ga)
        # self.gaGroup                 =   'gaGroup'
        # # known uids
        # self.token_subject           =   'token_subject'

        
        
        self.myDict = {
                self.configTimer: None,
                
                self.notes: None,
                #self.sieaName: None,

                self.highPriority_url: None,
                self.mediumPriority_url: None,
                self.lowPriority_url: None,
                self.highPriorityExpress_url: None,
                self.mediumPriorityExpress_url: None,
                self.lowPriorityExpress_url: None,

                self.reset_url:None,
  
                self.content_type: None,
                self.http_proxy: None,
                self.restTimeout: None,

                self.cTopics: None,
                self.cServers: None,
                self.cClient_id: None,
                self.cAuto_offset_reset: None,
                self.cEnable_auto_commit: None,
                
                # self.baGroup: None,
                # self.gaGroup: None,
                #
                # self.token_subject:None,
                          
                }
       
        


    def get_config_data(self, con, configuration_data):
        if con == None: 
            configuration_file = configuration_data
            try:  
                configData = pd.read_csv(configuration_file,sep='\t',comment='#',header=None,names=['pName','pValue'])
            except:
                return None
        else:         
            try:
                configuration_table = configuration_data
                configData = pd.read_sql('select * from '+ configuration_table + ';', con=con) 
            except:
                return None
            
        configData = configData.applymap(lambda x : str.strip(x) if isinstance(x,str) else x)    
            
        #return (configData.dropna())
        return (configData)
    
    
    def get_config_field_multiDimensional(self, parameterTable, field, multidimensional=False):
        pValueList = parameterTable[parameterTable.pName==field].pValue
        parameterValue = []
        parameterDict = {}
        for r in pValueList:
            if multidimensional:
                #parameterValue.append((r,parameterTable[parameterTable.pName==field][parameterTable.pValue==r].to_dict())) 
                slice1 = parameterTable[parameterTable.pName==field]
                slice2 = slice1[slice1.pValue==r].iloc[0]
                parameterDict = slice2.to_dict()
                parameterValue.append((r,parameterDict))
            else:
                parameterValue.append(r)
        return parameterValue
    
    def get_config_field(self, parameterTable, field, first=True, wholestring=False):
        s = parameterTable[parameterTable.pName==field].pValue
        parameterValue = []
        for r in s:
            if not wholestring:
                vals = r.split()
                parameterValue.append(vals)
            else:
                parameterValue.append(r)
        
        if first and len(parameterValue) > 0:
            parameterValue = parameterValue[0]
            
        return parameterValue
   

