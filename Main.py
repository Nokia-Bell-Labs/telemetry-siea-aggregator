# Copyright 2022 Nokia
# Licensed under the BSD 3-Clause License.
# SPDX-License-Identifier: BSD-3-Clause

'''
@author: joerg.abendroth
@author: norbert.goetze
'''


from Classes.AggregatorService import KafkaEventHandler

import time
import datetime

import sys
import pandas as pd
import numpy as np


from Utils.CommandLine import get_options




def main():

    options = get_options()
    
    options_str = ['%20s: %s' % ('--' + key, value) for key, value in options.__dict__.items()]
    print('Options:\n%s' % '\n'.join(options_str))
    
    time.sleep(60)  
    eventHandler = KafkaEventHandler(options)
    
    print('numpy version = %s' % np.__version__)
    print('pandas version = %s' % pd.__version__)
    
    try:
        error = False
        error = eventHandler.aggregator()
 
    except Exception as ex:
        print('Main Loop Exception: %s' % ex)
            
            

if __name__ == '__main__':
    main()