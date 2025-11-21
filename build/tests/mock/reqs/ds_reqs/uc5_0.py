from adamapi import Auth, Datasets, Search, GetData
from datetime import datetime, timezone

ADAM_API_KEY = "@@@"
ADAM_ENDPOINT_URL = "https://adam.apps.eo4eu.eu/"

a=Auth()
a.setKey(ADAM_API_KEY)
a.setAdamCore(ADAM_ENDPOINT_URL)
a.authorize()
data=GetData(a)

productIDs = ['T33SWC_20240104T094319_B02_10m.jp2', 'T33SWB_20240104T094319_B02_10m.jp2', 'T33SWA_20240104T094319_B02_10m.jp2', 'T33SVA_20240104T094319_B02_10m.jp2', 'T33SVB_20240104T094319_B02_10m.jp2', 'T33SVC_20240104T094319_B02_10m.jp2']
for productID in productIDs:
	image = data.getData('###:S2_MSIL2A_B02_10m',"GetFile",asynchronous=False,compress=True,rest=False,filters={"productId":productID},outputDir='')
