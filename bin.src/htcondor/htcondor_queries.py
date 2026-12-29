#!/usr/bin/env python

import time
import datetime
import json
import os
import classad
import htcondor2 as htcondor
from opensearchpy import OpenSearch

def configure_htcondor():

    htcondor.param['SEC_CLIENT_AUTHENTICATION_METHODS'] = 'SSL FS IDTOKENS FS_REMOTE'
    htcondor.param['SEC_CLIENT_AUTHENTICATION'] = 'OPTIONAL'
    htcondor.param['SEC_CLIENT_INTEGRITY'] = 'OPTIONAL'
    htcondor.param['SEC_CLIENT_ENCRYPTION'] = 'OPTIONAL'

def detect_site_from_job(jobjson):
    # attempt to determine run site based on classad info
    glidein_site0 = jobjson.get('MachineAttrGLIDEIN_Site0', "")
    if glidein_site0 is not None and len(glidein_site0) > 0:
        return glidein_site0.upper()
    gridresource = jobjson.get('GridResource')
    if gridresource is not None:
        if "slac.stanford.edu" in gridresource:
            return "SLAC"
        elif "in2p3.fr" in gridresource:
            return "IN2P3"
        elif "gridpp.rl.ac.uk" in gridresource:
            return "RAL"
        elif "lancs.ac.uk" in gridresource:
            return "LANCS"
    startdname = jobjson.get('StartdName')
    if startdname is not None:
        if "slac.stanford.edu" in startdname:
            return "SLAC"
        elif "in2p3.fr" in startdname:
            return "IN2P3"
        elif "gridpp.rl" in startdname:
            return "RAL"
        elif "private.dns.zone" in startdname:
            return "LANCS"
    rhost = jobjson.get('RemoteHost')
    if rhost is not None:
        if "slac.stanford.edu" in rhost or "htcondor-green" in rhost:
            return "SLAC"
        elif "in2p3.fr" in rhost:
            return "IN2P3"
        elif "gridpp.rl" in rhost:
            return "RAL"
        elif "private.dns.zone" in rhost:
            return "LANCS"
        else:
            print(f"RemoteHost not set to an expected value."
                  f" It is {rhost}.")
    runsite = jobjson.get('bps_runsite')
    if runsite is not None:
        runsite = runsite.upper()
        if runsite not in ["IN2P3", "LANCS", "RAL", "SLAC"]:
            print(f"Fall through to bps_runsite. Value: {runsite}."
                  f" RemoteHost: {rhost}."
                  f" startdname: {startdname}."
                  f" GridResource: {gridresource}.")
        return runsite
    runsite = jobjson.get('JobNodeset')
    if runsite is not None:
        runsite = runsite.upper()
        if runsite not in ["IN2P3", "LANCS", "RAL", "SLAC"]:
            print(f"Fall through to JobNodeset. Value: {runsite}."
                  f" RemoteHost: {rhost}."
                  f" startdname: {startdname}."
                  f" GridResource: {gridresource}.")
        return runsite
    return None

# sampling interval in seconds
sample_interval = 15
# max run time in seconds. So sample every sample_interval seconds up to max_run.
max_run = 60
debug = False
host = "usdf-opensearch.slac.stanford.edu"
port = 443
auth = ("condor", os.environ['OSPWD'])
client = OpenSearch(hosts = [{'host': host, "port": port}],
                    http_compress= True,
                    http_auth=auth,
                    use_ssl = True,
                    verify_certs = True,
                    ssl_assert_hostname= False,
                    ssl_show_warn = False,
                    max_retries = 3,
                    retry_on_timeout = True,
                    retry_on_status = (401, 429, 502, 503, 504)
                    )

os_index_name = 'htcondor-dev-totals-v2'

# define a "standard" memory per core value
memory_slot = 4096.0

# for localhost to work unauthenticated, you must run on
# the machine where the collector is located (usually sdfiana012).
mycoll = ['localhost:9618', '134.79.23.185:9618']

configure_htcondor()
scheddads = None

for icoll in mycoll:
    coll = htcondor.Collector(icoll)
    if scheddads is None:
        try:
            scheddads = coll.locateAll(htcondor.DaemonTypes.Schedd)
        except:
            failtime = datetime.datetime.fromtimestamp(time.time())
            print(f"{failtime}: Failure to locate schedds on {icoll}."
                  " Data from schedds reporting to this collector will"
                  " be missing.")
    else:
        try:
            scheddads += coll.locateAll(htcondor.DaemonTypes.Schedd)
        except:
            failtime = datetime.datetime.fromtimestamp(time.time())
            print(f"{failtime}: Failure to locate schedds on {icoll}."
                  " Data from schedds reporting to this collector will"
                  " be missing.")

run_constraint = 'JobStatus==2&&JobUniverse!=7'
idle_constraint = 'JobStatus==1&&JobUniverse!=7'
dagman_constraint = 'JobUniverse!=7'

stats = ["ClusterId","ProcId","JobStatus","JobUniverse",
               "QDate","ServerTime","JobCurrentStartDate","RemoteUserCpu",
               "EnteredCurrentStatus", "MachineAttrGLIDEIN_Site0"]
extra_stats=[
    "Owner","AccountingGroup", "CpusProvisioned","NumRestarts",
    "NumJobStarts","RemoteUserCpu", "RequestMemory",
    "RequestDisk", "RequestCpus", "ResidentSetSize_RAW",
    "DiskUsage_RAW", "HoldReason", "HoldReasonCode",
    "HoldReasonSubcode", "bps_job_name", "bps_job_label",
    "bps_campaign", "bps_job_quanta", "bps_job_summary",
    "bps_operator", "bps_payload", "bps_project",
    "bps_run", "bps_run_quanta", "bps_runsite",
    "JobNodeset", "StartdName", "GridResource", "RemoteHost"
    ]


start_time = time.time()
jobs = []
dictlist = []
nsamples = 0
totals_by_schedd = {}
queries_by_schedd = {}
timestamp = int(start_time)

jobkeys = ["Idle", "Running", "Held", "TotalCpus", "TotalRemoteUserCpu",
           "TotalWallTime", "WeightedCpus", "Efficiency"]           

tprev = start_time
while time.time() < start_time + max_run:
    tnow = time.time()
    # if we don't have enough time to run again before max_run, bail out
    if tnow + sample_interval > start_time + max_run:
        break
    # if it isn't time to sample again yet, wait until it is
    if tnow < tprev + sample_interval and nsamples>0:
        time.sleep(tprev + sample_interval - tnow)
    tprev = time.time()

    for ischedd in scheddads:
        schedd = htcondor.Schedd(ischedd)
        scheddname = ischedd.get("name")
        jobs = []
        try:
            jobs = schedd.query(dagman_constraint,
                            stats+extra_stats)
            queries_by_schedd[scheddname] = queries_by_schedd.get(scheddname, 0) + 1
        except Exception as e:
            failtime = datetime.datetime.fromtimestamp(time.time())
            print(f"Failure to query {scheddname} at {failtime}:")
            print(str(e))
            continue
        # assume we're OK with 1-second accuracy
        sitename = ""
        sitefromschedd = False
        if "sdf.slac.stanford.edu" in scheddname:
            sitename = "SLAC"
            sitefromschedd = True
        # add stuff for other sites here down the road
        else:
            sitename = "UNKNOWN"
        stotals = totals_by_schedd.setdefault(scheddname, {})
        for ijob in jobs:
            #convert to json
            jobjson = json.loads(ijob.printJson())
            if not sitefromschedd:
                # determine the run site per job, defaulting to UNKNOWN
                # when no classad attribute identifies the site
                jobsite = detect_site_from_job(jobjson)
                if jobsite is not None:
                    sitename = jobsite
                else:
                    sitename = "UNKNOWN"

            if sitename not in stotals.keys():
                stotals[sitename] = {}
            if jobjson['Owner'] not in stotals[sitename].keys():
                stotals[sitename][jobjson['Owner']] = {}
            if 'bps_run' not in jobjson.keys():
                jobjson['bps_run'] = "undefined"
            if 'bps_job_label' not in jobjson.keys():
                jobjson['bps_job_label'] = "undefined"
            if jobjson['bps_run'] not in stotals[sitename][jobjson['Owner']].keys():
                stotals[sitename][jobjson['Owner']][jobjson['bps_run']] = {}
            if jobjson['bps_job_label'] not in stotals[sitename][jobjson['Owner']][jobjson['bps_run']].keys():
                stotals[sitename][jobjson['Owner']][jobjson['bps_run']][jobjson['bps_job_label']] = {}
                activedict = stotals[sitename][jobjson['Owner']][jobjson['bps_run']][jobjson['bps_job_label']]
                for jkey in jobkeys:
                    activedict[jkey] = 0
            activedict = stotals[sitename][jobjson['Owner']][jobjson['bps_run']][jobjson['bps_job_label']]
            
            if jobjson['JobStatus'] == 1:
                activedict['Idle'] += 1
            elif jobjson['JobStatus'] == 2:
                activedict['Running'] += 1
                ncpu = 1
                if "CpusProvisioned" in jobjson.keys():
                    ncpu = jobjson['CpusProvisioned']
                else:
                    ncpu = jobjson['RequestCpus']
                activedict['TotalCpus'] += ncpu
                try:
                    activedict['WeightedCpus'] += max(jobjson['RequestMemory']/memory_slot, ncpu)
                except:
                    #try to fix it by forcing an evaluation of the RequestMemory classad of the job
                    try:
                        activedict['WeightedCpus'] += max(ijob.eval("RequestMemory")/memory_slot, ncpu)
                    except:
                        print(f"{start_time}: Still a problem with WeightedCpus")
                        activedict['WeightedCpus'] += ncpu
                activedict['TotalRemoteUserCpu'] += jobjson['RemoteUserCpu']
                activedict['TotalWallTime'] += (tprev - jobjson['EnteredCurrentStatus'])*ncpu
            elif jobjson['JobStatus'] == 5:
                activedict['Held'] += 1
    nsamples += 1

# Now we have the json, let's push the record to the index, if we actually found anything

# average each schedd's totals by its own number of successful queries,
# then add up the per-schedd averages across schedds
def scale_totals(totals, nsched):
    scaled = {}
    for key, val in totals.items():
        if isinstance(val, dict):
            scaled[key] = scale_totals(val, nsched)
        else:
            scaled[key] = val / nsched
    return scaled

def add_totals(dest, src):
    for key, val in src.items():
        if isinstance(val, dict):
            add_totals(dest.setdefault(key, {}), val)
        else:
            dest[key] = dest.get(key, 0) + val

totals = {}
for scheddname, stotals in totals_by_schedd.items():
    nsched = queries_by_schedd.get(scheddname, 0)
    if nsched > 0:
        add_totals(totals, scale_totals(stotals, nsched))

if True:
#if totals['AllIdle'] > 0 or totals['AllRunning'] > 0 or totals['AllHeld'] > 0:
    for totkey, totval in totals.items():
        if totkey != "timestamp":
            for okey, oval in totval.items():
                for bkey, bval in oval.items():
                    for labkey, labval in bval.items():
                        tempdict = {"Owner": okey, "site": totkey, "bps_run": bkey,
                                    "bps_job_label": labkey, "timestamp": timestamp}
                        for jkey, jval in labval.items():
                            if jkey != "Efficiency":
                                tempdict[jkey] = jval
                        if labval['TotalWallTime'] > 0:
                            labval['Efficiency'] = 1.0*labval['TotalRemoteUserCpu']/labval['TotalWallTime']
                            tempdict['Efficiency'] = labval['Efficiency']
                        else:
                            labval['Efficiency'] = 0
                            tempdict['Efficiency'] = 0
                        dictlist.append(tempdict)
    if debug:
        print(dictlist)

 # Finally, push the record

for idict in dictlist:
    try:
        result = client.index(index=os_index_name, body=idict)
    except Exception as e:
        logtime = datetime.datetime.fromtimestamp(start_time)
        print(f"{logtime}: Error uploading json to {os_index_name}.")
        print("Failure: " + str(e))
