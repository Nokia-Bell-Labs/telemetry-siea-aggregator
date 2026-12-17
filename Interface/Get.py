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
# http://192.168.1.228:17643/api/models/describe/task-status/6095048eca6a07c16eccf549

class Get():
    
    data = ""

    def __init__(self, name, url, headersDict, timeout, proxyDict, printout=False):
        self.name = name
        self.timeout = timeout
        self.url = url
        self.response = None
        self.printout = printout
        
        self.proxyDict = proxyDict        
        self.headersDict = headersDict
        
    def __str__(self): 
        return self.name  
    
    def send(self, jid):
        if '127.0.0.1:5000' in self.url:
            # this is a local PC test
            jid = ''               
        if jid!="":
            modifiedUrl = "%s%s" % (self.url, jid)
        else:
            modifiedUrl = self.url
            
        #logging.info("%s: launching GET with URL %s and proxy %s" % (self.name, modifiedUrl, self.proxyDict))    
        logging.info("%s: launching GET with URL %s" % (self.name, modifiedUrl))    
        # Don't use the proxy if AMB is accessed over the Internet
        #self.response = requests.get(modifiedUrl, headers=self.headersDict, timeout=self.timeout, proxies=self.proxyDict)
        self.response = requests.get(modifiedUrl, headers=self.headersDict, timeout=self.timeout)
        #print(modifiedUrl)
        #self.response = requests.get(modifiedUrl, headers=self.headersDict)
    
        if self.printout:
            logging.info ("******************")
            logging.info ("GET(%s) response code: %s" % (self.name, str(self.response.status_code)))
            logging.info ("******************")
            #logging.info ("GET(%s) response text: %s" % (self.name, str(self.response.text[:50]+'...')))
            logging.info ("GET(%s) response text: %s" % (self.name, str(self.response.text)))
            logging.info ("******************")
        
        return self.response


                
            
 