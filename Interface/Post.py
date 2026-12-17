# Copyright 2026 Nokia
# Licensed under the BSD 3-Clause License.
# SPDX-License-Identifier: BSD-3-Clause

'''
@author: Joerg.Abendroth
@author: norbert.goetze
'''

import json
import requests
from requests.auth import HTTPDigestAuth
import logging


class DummyResponse():
    def __init__(self, issue):
        self.code = 414
        self.text = json.dumps({"Foo": "Bar Active -> %s" % issue})
    def status_code(self):
        return self.code
    def text(self):
        return self.text     


class Post():
    
    data = ""

    def __init__(self, name, url, headersDict, timeout, proxyDict, printout=False):
        self.name = name
        self.timeout = timeout
        self.url = url
        self.printout = printout
        
        self.proxyDict = proxyDict        
        self.headersDict = headersDict
        #self.session = requests.Session()
        
    def __str__(self): 
        return self.name  
    
    def send(self, data):
        self.response = None             
        logging.info("%s: launching POST with URL %s" % (self.name, self.url))          
        if not isinstance(data, str):
            # compact printing           
            data_json = json.dumps(data)
        else:
            data_json = data        
        if self.printout:
            #logging.info("%s: sending data: %s" % (self.name, data_json[:500]+'...'))
            logging.info("%s: sending data: %s" % (self.name, data_json))
        

        try:
            self.response = requests.post(self.url, data=data_json, headers=self.headersDict, timeout=self.timeout)
            #self.response = requests.post(self.url, data=data_json, headers=self.headersDict)
        except Exception as ex:
            dummy = DummyResponse(ex)
            return dummy
            #return None
    
        if self.printout:
            logging.info ("******************")
            logging.info ("POST(%s) response code: %s" % (self.name, str(self.response.status_code)))
            logging.info ("******************")
            #logging.info ("POST(%s) response text: %s" % (self.name, str(self.response.text[:500]+'...')))
            logging.info ("POST(%s) response text: %s" % (self.name, str(self.response.text)))
            logging.info ("******************")
        

        return self.response
    


                
            
 