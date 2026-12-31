// SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
// SPDX-FileCopyrightText: 2019 free5GC.org
// SPDX-FileCopyrightText: 2024 Canonical Ltd
//
// SPDX-License-Identifier: Apache-2.0
//

package configapi

import (
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/5GC-DEV/openapi-cdac/v2/models"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/omec-project/webconsole/backend/logger"
	"github.com/omec-project/webconsole/backend/webui_context"
	"github.com/omec-project/webconsole/configmodels"
	"github.com/omec-project/webconsole/dbadapter"
	"go.mongodb.org/mongo-driver/v2/bson"
)

var httpsClient *http.Client

const (
	ambr1000Kbps               = "1000 Kbps"
	errorFetchSubscriberRecord = "failed to fetch the requested subscriber record from DB"
	errorRetrieveSubscriber    = "failed to retrieve subscriber"
	sampleMsisdn               = "msisdn-0900000000"
	subscCatAether             = "aether"
)

func init() {
	httpsClient = &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		},
	}
}

func sliceToByte(data []map[string]any) ([]byte, error) {
	ret, err := json.Marshal(data)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal data: %w", err)
	}
	return ret, nil
}

func setCorsHeader(c *gin.Context) {
	c.Writer.Header().Set("Access-Control-Allow-Origin", "*")
	c.Writer.Header().Set("Access-Control-Allow-Credentials", "true")
	c.Writer.Header().Set("Access-Control-Allow-Headers", "Content-Type, Content-Length, Accept-Encoding, X-CSRF-Token, Authorization, accept, origin, Cache-Control, X-Requested-With")
	c.Writer.Header().Set("Access-Control-Allow-Methods", "POST, OPTIONS, GET, PUT, PATCH, DELETE")
}

func sendResponseToClient(c *gin.Context, response *http.Response) {
	var jsonData any
	if err := json.NewDecoder(response.Body).Decode(&jsonData); err != nil {
		logger.DbLog.Errorf("failed to decode response: %+v", err)
		c.JSON(http.StatusInternalServerError, gin.H{errorKey: "failed to decode response"})
		return
	}
	c.JSON(response.StatusCode, jsonData)
}

func GetSampleJSON(c *gin.Context) {
	setCorsHeader(c)

	logger.WebUILog.Infoln("Get a JSON Example")

	var subsData configmodels.SubsData

	var authSubsData models.AuthenticationSubscription
	authSubsData.SetAuthenticationManagementField("8000")
	authSubsData.SetAuthenticationMethod(models.AUTHMETHOD__5_G_AKA)    // "5G_AKA", "EAP_AKA_PRIME"
	authSubsData.SetEncOpcKey("981d464c7c52eb6e5036234984ad0bcf")       // Required
	authSubsData.SetEncPermanentKey("5122250214c33e723a5dd523fc145fc0") // Required

	nssais := models.NewNssaiWithDefaults()
	nssais.SetDefaultSingleNssais([]models.Snssai{
		{
			Sst: 1,
			Sd:  new("010203"),
		},
		{
			Sst: 1,
			Sd:  new("112233"),
		},
	})
	nssais.SetSingleNssais([]models.Snssai{
		{
			Sst: 1,
			Sd:  new("010203"),
		},
		{
			Sst: 1,
			Sd:  new("112233"),
		},
	})
	nullableNssai := models.NewNullableNssai(nssais)

	amDataData := models.AccessAndMobilitySubscriptionData{
		Gpsis: []string{
			sampleMsisdn,
		},
		Nssai:            *nullableNssai,
		SubscribedUeAmbr: models.NewAmbr(ambr1000Kbps, ambr1000Kbps),
	}

	arp := models.NewArpWithDefaults()
	arp.SetPriorityLevel(8)
	arp.SetPreemptCap(models.PREEMPTIONCAPABILITY_MAY_PREEMPT)
	arp.SetPreemptVuln(models.PREEMPTIONVULNERABILITY_PREEMPTABLE)
	subscribeDefaultQos := models.NewSubscribedDefaultQos(9, *arp)
	subscribeDefaultQos.SetPriorityLevel(8)
	smDataData := []models.SessionManagementSubscriptionData{
		{
			SingleNssai: models.Snssai{
				Sst: 1,
				Sd:  new("010203"),
			},
			DnnConfigurations: &map[string]models.DnnConfiguration{
				dnnInternet: {
					PduSessionTypes: models.PduSessionTypes{
						DefaultSessionType:  models.PDUSESSIONTYPE_IPV4.Ptr(),
						AllowedSessionTypes: []models.PduSessionType{models.PDUSESSIONTYPE_IPV4},
					},
					SscModes: models.SscModes{
						DefaultSscMode:  models.SSCMODE_SSC_MODE_1,
						AllowedSscModes: []models.SscMode{models.SSCMODE_SSC_MODE_1},
					},
					SessionAmbr:     models.NewAmbr(ambr1000Kbps, ambr1000Kbps),
					Var5gQosProfile: subscribeDefaultQos,
				},
			},
		},
		{
			SingleNssai: models.Snssai{
				Sst: 1,
				Sd:  new("112233"),
			},
			DnnConfigurations: &map[string]models.DnnConfiguration{
				dnnInternet: {
					PduSessionTypes: models.PduSessionTypes{
						DefaultSessionType:  models.PDUSESSIONTYPE_IPV4.Ptr(),
						AllowedSessionTypes: []models.PduSessionType{models.PDUSESSIONTYPE_IPV4},
					},
					SscModes: models.SscModes{
						DefaultSscMode:  models.SSCMODE_SSC_MODE_1,
						AllowedSscModes: []models.SscMode{models.SSCMODE_SSC_MODE_1},
					},
					SessionAmbr:     models.NewAmbr(ambr1000Kbps, ambr1000Kbps),
					Var5gQosProfile: subscribeDefaultQos,
				},
			},
		},
	}

	smfSelData := models.SmfSelectionSubscriptionData{
		SubscribedSnssaiInfos: &map[string]models.SnssaiInfo{
			"01010203": {
				DnnInfos: []models.DnnInfo{
					{
						Dnn: models.AccessAndMobilitySubscriptionDataSubscribedDnnListInner{
							String: new(dnnInternet),
						},
					},
				},
			},
			"01112233": {
				DnnInfos: []models.DnnInfo{
					{
						Dnn: models.AccessAndMobilitySubscriptionDataSubscribedDnnListInner{
							String: new(dnnInternet),
						},
					},
				},
			},
		},
	}

	amPolicyData := models.AmPolicyData{
		SubscCats: []string{
			subscCatAether,
		},
	}

	smPolicyData := models.SmPolicyData{
		SmPolicySnssaiData: map[string]models.SmPolicySnssaiData{
			"01010203": {
				Snssai: models.Snssai{
					Sd:  new("010203"),
					Sst: 1,
				},
				SmPolicyDnnData: &map[string]models.SmPolicyDnnData{
					dnnInternet: {
						Dnn: dnnInternet,
					},
				},
			},
			"01112233": {
				Snssai: models.Snssai{
					Sd:  new("112233"),
					Sst: 1,
				},
				SmPolicyDnnData: &map[string]models.SmPolicyDnnData{
					dnnInternet: {
						Dnn: dnnInternet,
					},
				},
			},
		},
	}

	servingPlmnId := "20893"
	ueId := "imsi-2089300007487"

	subsData = configmodels.SubsData{
		PlmnID:                            servingPlmnId,
		UeId:                              ueId,
		AuthenticationSubscription:        authSubsData,
		AccessAndMobilitySubscriptionData: amDataData,
		SessionManagementSubscriptionData: smDataData,
		SmfSelectionSubscriptionData:      smfSelData,
		AmPolicyData:                      amPolicyData,
		SmPolicyData:                      smPolicyData,
	}
	c.JSON(http.StatusOK, subsData)
}

// GetSubscribers godoc
//
// @Description  Return the list of subscribers
// @Tags         Subscribers
// @Produce      json
// @Security     BearerAuth
// @Success      200  {object}  configmodels.SubsListIE  "List of subscribers. Null if there are no subscribers"
// @Failure      401  {object}  nil                      "Authorization failed"
// @Failure      403  {object}  nil                      "Forbidden"
// @Failure      500  {object}  nil                      "Error retrieving subscribers"
// @Router      /api/subscriber/  [get]
func GetSubscribers(c *gin.Context) {
	setCorsHeader(c)

	logger.WebUILog.Infoln("Get All Subscribers List")

	subsList := make([]configmodels.SubsListIE, 0)
	amDataList, errGetMany := dbadapter.CommonDBClient.RestfulAPIGetMany(amDataColl, bson.M{})
	if errGetMany != nil {
		logger.DbLog.Errorf("failed to retrieve subscribers list with error: %+v", errGetMany)
		c.JSON(http.StatusInternalServerError, gin.H{errorKey: "failed to retrieve subscribers list"})
		return
	}
	for _, amData := range amDataList {
		ueId, ok := amData[ueIdKey].(string)
		if !ok || ueId == "" {
			logger.DbLog.Warnf("skipping subscriber list record with invalid ueId: %v", amData[ueIdKey])
			continue
		}
		tmp := configmodels.SubsListIE{UeId: ueId}

		if servingPlmnId, plmnIdExists := amData[servingPlmnIdKey]; plmnIdExists {
			tmp.PlmnID, _ = servingPlmnId.(string)
		}

		// GPSIs hold the subscriber's MSISDN in the standard "msisdn-<number>" form.
		var amSub models.AccessAndMobilitySubscriptionData
		if err := json.Unmarshal(configmodels.MapToByte(amData), &amSub); err != nil {
			logger.DbLog.Errorf("failed to decode am data for subscriber %s: %+v", ueId, err)
		} else {
			for _, gpsi := range amSub.GetGpsis() {
				if strings.HasPrefix(gpsi, "msisdn-") {
					tmp.Msisdn = gpsi
					break
				}
			}
		}

		// Authentication data is stored in the separate authentication DB. Keep the
		// subscriber row usable if that DB is temporarily unavailable.
		if dbadapter.AuthDBClient != nil {
			authData, authErr := dbadapter.AuthDBClient.RestfulAPIGetOne(authSubsDataColl, bson.M{ueIdKey: ueId})
			if authErr != nil {
				logger.DbLog.Errorf("failed to retrieve auth data for subscriber %s: %+v", ueId, authErr)
			} else if authData != nil {
				var authSub models.AuthenticationSubscription
				if err := json.Unmarshal(configmodels.MapToByte(authData), &authSub); err != nil {
					logger.DbLog.Errorf("failed to decode auth data for subscriber %s: %+v", ueId, err)
				} else {
					tmp.Opc = authSub.GetEncOpcKey()
					tmp.Key = authSub.GetEncPermanentKey()
					tmp.AuthenticationMethod = string(authSub.GetAuthenticationMethod())
					sequenceNumber := authSub.GetSequenceNumber()
					tmp.SequenceNumber = sequenceNumber.GetSqn()
				}
			}
		}

		subsList = append(subsList, tmp)
	}

	c.JSON(http.StatusOK, subsList)
}

// GetSubscriberByID godoc
//
// @Description  Get subscriber by IMSI (UE ID)
// @Tags         Subscribers
// @Param        imsi    path    string    true    "IMSI (UE ID)"    example(imsi-208930100007487)
// @Produce      json
// @Security     BearerAuth
// @Success      200  {object}  nil  "Subscriber"
// @Failure      401  {object}  nil  "Authorization failed"
// @Failure      403  {object}  nil  "Forbidden"
// @Failure      404  {object}  nil  "Subscriber not found"
// @Failure      500  {object}  nil  "Error retrieving subscriber"
// @Router      /api/subscriber/{imsi}  [get]
func GetSubscriberByID(c *gin.Context) {
	setCorsHeader(c)

	logger.WebUILog.Infoln("Get One Subscriber Data")

	ueId := c.Param(ueIdKey)
	filterUeIdOnly := bson.M{ueIdKey: ueId}

	var subsData configmodels.SubsData

	authSubsDataInterface, err := dbadapter.AuthDBClient.RestfulAPIGetOne(authSubsDataColl, filterUeIdOnly)
	if err != nil {
		logger.DbLog.Errorf("failed to fetch authentication subscription data from DB: %+v", err)
		c.JSON(http.StatusInternalServerError, gin.H{errorKey: errorFetchSubscriberRecord})
		return
	}
	amDataDataInterface, err := dbadapter.CommonDBClient.RestfulAPIGetOne(amDataColl, filterUeIdOnly)
	if err != nil {
		logger.DbLog.Errorf("failed to fetch am data from DB: %+v", err)
		c.JSON(http.StatusInternalServerError, gin.H{errorKey: errorFetchSubscriberRecord})
		return
	}
	smDataDataInterface, err := dbadapter.CommonDBClient.RestfulAPIGetMany(smDataColl, filterUeIdOnly)
	if err != nil {
		logger.DbLog.Errorf("failed to fetch sm data from DB: %+v", err)
		c.JSON(http.StatusInternalServerError, gin.H{errorKey: errorFetchSubscriberRecord})
		return
	}
	smfSelDataInterface, err := dbadapter.CommonDBClient.RestfulAPIGetOne(smfSelDataColl, filterUeIdOnly)
	if err != nil {
		logger.DbLog.Errorf("failed to fetch smf selection data from DB: %+v", err)
		c.JSON(http.StatusInternalServerError, gin.H{errorKey: errorFetchSubscriberRecord})
		return
	}
	amPolicyDataInterface, err := dbadapter.CommonDBClient.RestfulAPIGetOne(amPolicyDataColl, filterUeIdOnly)
	if err != nil {
		logger.DbLog.Errorf("failed to fetch am policy data from DB: %+v", err)
		c.JSON(http.StatusInternalServerError, gin.H{errorKey: errorFetchSubscriberRecord})
		return
	}
	smPolicyDataInterface, err := dbadapter.CommonDBClient.RestfulAPIGetOne(smPolicyDataColl, filterUeIdOnly)
	if err != nil {
		logger.DbLog.Errorf("failed to fetch sm policy data from DB: %+v", err)
		c.JSON(http.StatusInternalServerError, gin.H{errorKey: errorFetchSubscriberRecord})
		return
	}
	// If all fetched data is empty, return 404 error
	if authSubsDataInterface == nil &&
		amDataDataInterface == nil &&
		smDataDataInterface == nil &&
		smfSelDataInterface == nil &&
		amPolicyDataInterface == nil &&
		smPolicyDataInterface == nil {
		logger.WebUILog.Errorf("subscriber with ID %s not found", ueId)
		c.JSON(http.StatusNotFound, gin.H{errorKey: fmt.Sprintf("subscriber with ID %s not found", ueId)})
		return
	}

	var authSubsData models.AuthenticationSubscription
	if authSubsDataInterface != nil {
		err := json.Unmarshal(configmodels.MapToByte(authSubsDataInterface), &authSubsData)
		if err != nil {
			logger.WebUILog.Errorf("error unmarshalling authentication subscription data: %+v", err)
			c.JSON(http.StatusInternalServerError, gin.H{errorKey: errorRetrieveSubscriber})
			return
		}
	}

	var amDataData models.AccessAndMobilitySubscriptionData
	if amDataDataInterface != nil {
		err := json.Unmarshal(configmodels.MapToByte(amDataDataInterface), &amDataData)
		if err != nil {
			logger.WebUILog.Errorf("error unmarshalling access and mobility subscription data: %+v", err)
			c.JSON(http.StatusInternalServerError, gin.H{errorKey: errorRetrieveSubscriber})
			return
		}
	}

	var smDataData []models.SessionManagementSubscriptionData
	if smDataDataInterface != nil {
		bytesData, err := sliceToByte(smDataDataInterface)
		if err != nil {
			logger.WebUILog.Errorf("failed to convert slice to byte: %+v", err)
			c.JSON(http.StatusInternalServerError, gin.H{errorKey: errorRetrieveSubscriber})
			return
		}
		err = json.Unmarshal(bytesData, &smDataData)
		if err != nil {
			logger.WebUILog.Errorf("error unmarshalling session management subscription data: %+v", err)
			c.JSON(http.StatusInternalServerError, gin.H{errorKey: errorRetrieveSubscriber})
			return
		}
	}

	var smfSelData models.SmfSelectionSubscriptionData
	if smfSelDataInterface != nil {
		err := json.Unmarshal(configmodels.MapToByte(smfSelDataInterface), &smfSelData)
		if err != nil {
			logger.WebUILog.Errorf("error unmarshalling smf selection subscription data: %+v", err)
			c.JSON(http.StatusInternalServerError, gin.H{errorKey: errorRetrieveSubscriber})
			return
		}
	}

	var amPolicyData models.AmPolicyData
	if amPolicyDataInterface != nil {
		err := json.Unmarshal(configmodels.MapToByte(amPolicyDataInterface), &amPolicyData)
		if err != nil {
			logger.WebUILog.Errorf("error unmarshalling am policy data: %+v", err)
			c.JSON(http.StatusInternalServerError, gin.H{errorKey: errorRetrieveSubscriber})
			return
		}
	}

	var smPolicyData models.SmPolicyData
	if smPolicyDataInterface != nil {
		err := json.Unmarshal(configmodels.MapToByte(smPolicyDataInterface), &smPolicyData)
		if err != nil {
			logger.WebUILog.Errorf("error unmarshalling sm policy data: %+v", err)
			c.JSON(http.StatusInternalServerError, gin.H{errorKey: errorRetrieveSubscriber})
			return
		}
	}

	var servingPlmnId string
	if amDataDataInterface != nil {
		if plmnId, plmnIdExists := amDataDataInterface[servingPlmnIdKey]; plmnIdExists {
			servingPlmnId, _ = plmnId.(string)
		}
	}

	subsData = configmodels.SubsData{
		PlmnID:                            servingPlmnId,
		UeId:                              ueId,
		AuthenticationSubscription:        authSubsData,
		AccessAndMobilitySubscriptionData: amDataData,
		SessionManagementSubscriptionData: smDataData,
		SmfSelectionSubscriptionData:      smfSelData,
		AmPolicyData:                      amPolicyData,
		SmPolicyData:                      smPolicyData,
	}

	c.JSON(http.StatusOK, subsData)
}

// PostSubscriberByID godoc
//
// @Description  Create subscriber by IMSI (UE ID)
// @Tags         Subscribers
// @Param        imsi       path    string                           true    "IMSI (UE ID)"
// @Param        content    body    configmodels.SubsOverrideData    true    " "
// @Security     BearerAuth
// @Success      201  {object}  nil  "Subscriber created"
// @Failure      400  {object}  nil  "Invalid subscriber content"
// @Failure      401  {object}  nil  "Authorization failed"
// @Failure      403  {object}  nil  "Forbidden"
// @Failure      409  {object}  nil  "Subscriber already exists"
// @Failure      500  {object}  nil  "Error creating subscriber"
// @Router      /api/subscriber/{imsi}  [post]
func PostSubscriberByID(c *gin.Context) {
	setCorsHeader(c)
	requestID := uuid.New().String()
	var subsOverrideData configmodels.SubsOverrideData
	if err := c.ShouldBindJSON(&subsOverrideData); err != nil {
		logger.WebUILog.Errorf("Post One Subscriber Data - ShouldBindJSON failed: %+v request ID: %s", err, requestID)
		c.JSON(http.StatusBadRequest, gin.H{errorKey: "Invalid request body: failed to parse JSON.", requestIDKey: requestID})
		return
	}
	logger.WebUILog.Infof("%+v", subsOverrideData)

	ueId := c.Param(ueIdKey)
	if ueId == "" {
		c.JSON(http.StatusBadRequest, gin.H{errorKey: "Missing ueId in request URL", requestIDKey: requestID})
		return
	}

	logger.WebUILog.Infoln("Received Post Subscriber Data from Roc/Simapp:", ueId)
	logger.WebUILog.Debugf("Override Data: %+v", subsOverrideData)

	// Serializes the existence check and credential writes below against concurrent
	// POST/PUT/DELETE for the same IMSI so two requests can never interleave and publish
	// mismatched auth/amData records or race a delete.
	unlock := lockSubscriber(ueId)
	defer unlock()

	// Check if the IMSI already exists in the database
	filter := bson.M{ueIdKey: ueId}
	subscriber, err := dbadapter.CommonDBClient.RestfulAPIGetOne(amDataColl, filter)
	if err != nil {
		logger.DbLog.Errorf("failed querying subscriber existence for IMSI: %s; Error: %+v", ueId, err)
		c.JSON(http.StatusInternalServerError, gin.H{errorKey: fmt.Sprintf("failed to check subscriber: %s existence", ueId), requestIDKey: requestID})
		return
	} else if subscriber != nil {
		// amData alone isn't proof of a usable subscriber: an earlier create's amData write can
		// still land after its own credential was already rolled back or deleted (e.g. a delayed,
		// ambiguous write racing a DELETE for the same IMSI), leaving amData orphaned with no
		// matching authentication subscription. Only treat that as a conflict when a credential
		// actually backs it; otherwise self-heal by letting creation proceed and overwrite the
		// orphan, the same way every other partial-failure state in this file recovers.
		existingAuth, authCheckErr := dbadapter.AuthDBClient.RestfulAPIGetOne(authSubsDataColl, filter)
		if authCheckErr != nil {
			logger.DbLog.Errorf("failed querying authentication subscription existence for IMSI: %s; Error: %+v", ueId, authCheckErr)
			c.JSON(http.StatusInternalServerError, gin.H{errorKey: fmt.Sprintf("failed to check subscriber: %s existence", ueId), requestIDKey: requestID})
			return
		}
		if existingAuth != nil {
			logger.WebUILog.Errorf("subscriber %s already exists", ueId)
			c.JSON(http.StatusConflict, gin.H{errorKey: fmt.Sprintf("subscriber %s already exists", ueId), requestIDKey: requestID})
			return
		}
		logger.WebUILog.Warnf("amData for %s exists without a matching authentication subscription; treating as orphaned and proceeding with creation", ueId)
	}
	if subsOverrideData.OPc == "" || subsOverrideData.Key == "" || subsOverrideData.SequenceNumber == "" {
		c.JSON(http.StatusBadRequest, gin.H{errorKey: "Missing required authentication data: OPc and Key must be provided", requestIDKey: requestID})
		return
	}

	sqn := models.NewSequenceNumber()
	sqn.SetSqn(subsOverrideData.SequenceNumber)
	authSubsData := new(models.AuthenticationSubscription)
	authSubsData.SetAuthenticationMethod(models.AUTHMETHOD__5_G_AKA) // "5G_AKA", "EAP_AKA_PRIME"
	authSubsData.SetAuthenticationManagementField("8000")
	authSubsData.SetEncOpcKey(subsOverrideData.OPc)
	authSubsData.SetEncPermanentKey(subsOverrideData.Key)
	authSubsData.SetSequenceNumber(*sqn)

	logger.WebUILog.Infof("%+v", authSubsData)
	logger.WebUILog.Infof("Using OPc: %s, Key: %s, SeqNo: %s", subsOverrideData.OPc, subsOverrideData.Key, subsOverrideData.SequenceNumber)

	err = subscriberAuthenticationDataCreate(ueId, authSubsData)
	if err != nil {
		logger.WebUILog.Errorf("Failed to create subscriber %s: %+v request ID: %s", ueId, err, requestID)
		c.JSON(http.StatusInternalServerError, gin.H{
			errorKey:     fmt.Sprintf("Failed to create subscriber %s", ueId),
			requestIDKey: requestID,
			messageKey:   messageRequestIDDetails,
		})
		return
	}
	if subsOverrideData.MSISDN != "" {
		if err := handleSubscriberPostmsisdn(ueId, subsOverrideData.MSISDN); err != nil {
			logger.DbLog.Errorf("failed to update MSISDN for subscriber %s: %+v request ID: %s", ueId, err, requestID)
			c.JSON(http.StatusInternalServerError, gin.H{errorKey: fmt.Sprintf("Failed to update subscriber %s MSISDN", ueId), requestIDKey: requestID})
			return
		}
	}
	logger.WebUILog.Infof("Subscriber %s created successfully", ueId)

	c.JSON(http.StatusCreated, gin.H{})
}

// PutSubscriberByID godoc
//
// @Description  Update subscriber information by IMSI (UE ID)
// @Tags         Subscribers
// @Param        imsi       path    string                           true    "IMSI (UE ID)"
// @Param        content    body    configmodels.SubsData            true    "Updated subscriber details"
// @Security     BearerAuth
// @Success      204  {object}  nil  "Subscriber updated successfully"
// @Failure      400  {object}  nil  "Invalid subscriber content"
// @Failure      401  {object}  nil  "Authorization failed"
// @Failure      403  {object}  nil  "Forbidden"
// @Failure      404  {object}  nil  "Subscriber not found"
// @Failure      500  {object}  nil  "Error updating subscriber"
// @Router       /api/subscriber/{imsi}  [put]
func PutSubscriberByID(c *gin.Context) {
	setCorsHeader(c)
	logger.WebUILog.Infoln("Put One Subscriber Data")
	setCorsHeader(c)
	requestID := uuid.New().String()
	var subsOverrideData configmodels.SubsOverrideData
	if err := c.ShouldBindJSON(&subsOverrideData); err != nil {
		logger.WebUILog.Errorf("Put One Subscriber Data - ShouldBindJSON failed: %+v request ID: %s", err, requestID)
		c.JSON(http.StatusBadRequest, gin.H{errorKey: "Invalid request body: failed to parse JSON.", requestIDKey: requestID})
		return
	}

	ueId := c.Param(ueIdKey)
	logger.WebUILog.Infoln("Received Put Subscriber Data from Roc/Simapp:", ueId)

	// See PostSubscriberByID: serializes against concurrent POST/PUT/DELETE for the same IMSI.
	unlock := lockSubscriber(ueId)
	defer unlock()

	filter := bson.M{ueIdKey: ueId}
	subscriber, err := dbadapter.CommonDBClient.RestfulAPIGetOne(amDataColl, filter)
	if err != nil {
		logger.DbLog.Errorf("failed querying subscriber existence for IMSI: %s; Error: %+v", ueId, err)
		c.JSON(http.StatusInternalServerError, gin.H{errorKey: fmt.Sprintf("failed to check subscriber: %s existence", ueId), requestIDKey: requestID})
		return
	}
	if subscriber == nil {
		logger.WebUILog.Errorf("subscriber %s does not exist", ueId)
		c.JSON(http.StatusNotFound, gin.H{errorKey: fmt.Sprintf("subscriber %s does not exist", ueId)})
		return
	}
	if subsOverrideData.OPc == "" || subsOverrideData.Key == "" || subsOverrideData.SequenceNumber == "" {
		c.JSON(http.StatusBadRequest, gin.H{errorKey: "Missing required authentication data: OPc, Key and Sequence number must be provided", requestIDKey: requestID})
		return
	}
	sqn := models.NewSequenceNumber()
	sqn.SetSqn(subsOverrideData.SequenceNumber)
	authSubsData := new(models.AuthenticationSubscription)
	authSubsData.SetAuthenticationMethod(models.AUTHMETHOD__5_G_AKA)
	authSubsData.SetAuthenticationManagementField("8000")
	authSubsData.SetEncOpcKey(subsOverrideData.OPc)
	authSubsData.SetEncPermanentKey(subsOverrideData.Key)
	authSubsData.SetSequenceNumber(*sqn)

	err = subscriberAuthenticationDataUpdate(ueId, authSubsData)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			errorKey:     fmt.Sprintf("Failed to update subscriber %s", ueId),
			requestIDKey: requestID,
			messageKey:   messageRequestIDDetails,
		})
		return
	}
	if subsOverrideData.MSISDN != "" {
		if err := handleSubscriberPostmsisdn(ueId, subsOverrideData.MSISDN); err != nil {
			logger.DbLog.Errorf("failed to update MSISDN for subscriber %s: %+v request ID: %s", ueId, err, requestID)
			c.JSON(http.StatusInternalServerError, gin.H{errorKey: fmt.Sprintf("Failed to update subscriber %s MSISDN", ueId), requestIDKey: requestID})
			return
		}
	}
	logger.WebUILog.Infof("Subscriber %s updated successfully", ueId)
	c.JSON(http.StatusNoContent, gin.H{})
}

// handleSubscriberPostmsisdn synchronizes a subscriber MSISDN with AM data and
// its device-group slot. The write lock keeps slice/device-group provisioning
// from racing this update, matching the config-channel handler's behavior.
func handleSubscriberPostmsisdn(ueId, msisdn string) error {
	if msisdn == "" {
		return nil
	}
	rwLock.Lock()
	defer rwLock.Unlock()

	// Device groups store MSISDNs parallel to their IMSI list. Update the
	// matching slot as well so a later device-group or slice sync keeps the edit.
	bareImsi := strings.TrimPrefix(ueId, "imsi-")
	devGroup, err := dbadapter.CommonDBClient.RestfulAPIGetOne(devGroupDataColl, bson.M{"imsis": bareImsi})
	if err != nil {
		return fmt.Errorf("failed to find device group for IMSI %s: %w", bareImsi, err)
	}
	if devGroup != nil {
		var group configmodels.DeviceGroups
		if decodeErr := json.Unmarshal(configmodels.MapToByte(devGroup), &group); decodeErr != nil {
			return fmt.Errorf("failed to decode device group for IMSI %s: %w", bareImsi, decodeErr)
		}
		for index, imsi := range group.Imsis {
			if imsi != bareImsi {
				continue
			}
			if len(group.Msisdns) <= index {
				group.Msisdns = append(group.Msisdns, make([]string, index-len(group.Msisdns)+1)...)
			}
			group.Msisdns[index] = msisdn
			if _, updateErr := dbadapter.CommonDBClient.RestfulAPIPutOne(
				devGroupDataColl,
				bson.M{"group-name": group.DeviceGroupName},
				map[string]any{"msisdns": group.Msisdns},
			); updateErr != nil {
				return fmt.Errorf("failed to update device group MSISDN for IMSI %s: %w", bareImsi, updateErr)
			}
			break
		}
	}

	amData, err := dbadapter.CommonDBClient.RestfulAPIGetOne(amDataColl, bson.M{ueIdKey: ueId})
	if err != nil {
		return fmt.Errorf("failed to retrieve AM data for IMSI %s: %w", ueId, err)
	}
	if amData == nil {
		return fmt.Errorf("AM data for IMSI %s does not exist", ueId)
	}
	var amSub models.AccessAndMobilitySubscriptionData
	if decodeErr := json.Unmarshal(configmodels.MapToByte(amData), &amSub); decodeErr != nil {
		return fmt.Errorf("failed to decode AM data for IMSI %s: %w", ueId, decodeErr)
	}
	gpsis := amSub.GetGpsis()
	msisdnUpdated := false
	for index, gpsi := range gpsis {
		if strings.HasPrefix(gpsi, "msisdn-") {
			gpsis[index] = msisdn
			msisdnUpdated = true
			break
		}
	}
	if !msisdnUpdated {
		gpsis = append(gpsis, msisdn)
	}
	_, err = dbadapter.CommonDBClient.RestfulAPIPutOne(
		amDataColl,
		bson.M{ueIdKey: ueId},
		map[string]any{"gpsis": gpsis},
	)
	if err != nil {
		return fmt.Errorf("failed to update AM data MSISDN for IMSI %s: %w", ueId, err)
	}
	return nil
}

// Patch subscriber by IMSI(ueId) and PlmnID(servingPlmnId)
func PatchSubscriberByID(c *gin.Context) {
	setCorsHeader(c)
	logger.WebUILog.Infoln("Patch One Subscriber Data")
}

// DeleteSubscriberByID godoc
//
// @Description  Delete an existing subscriber
// @Tags         Subscribers
// @Param        imsi    path    string    true    "IMSI (UE ID)"
// @Security     BearerAuth
// @Success      204  {object}  nil  "Subscriber deleted successfully"
// @Failure      401  {object}  nil  "Authorization failed"
// @Failure      403  {object}  nil  "Forbidden"
// @Failure      500  {object}  nil  "Error deleting subscriber"
// @Router       /api/subscriber/{imsi}  [delete]
func DeleteSubscriberByID(c *gin.Context) {
	setCorsHeader(c)
	logger.WebUILog.Infoln("Delete One Subscriber Data")
	requestID := uuid.New().String()

	ueId := c.Param(ueIdKey)

	// See PostSubscriberByID: serializes against concurrent POST/PUT/DELETE for the same IMSI.
	// Must be acquired before updateSubscriberInDeviceGroups below, since that can already remove
	// this subscriber's amData; otherwise a concurrent POST could create a new generation in the
	// gap and have it wiped out by this delete.
	unlock := lockSubscriber(ueId)
	defer unlock()

	imsi := strings.TrimPrefix(ueId, "imsi-")
	statusCode, err := updateSubscriberInDeviceGroups(imsi)
	if err != nil {
		logger.WebUILog.Errorf("Failed to update subscriber: %+v request ID: %s", err, requestID)
		c.JSON(statusCode, gin.H{errorKey: "error deleting subscriber. Please check the log for details.", requestIDKey: requestID})
		return
	}
	if err = subscriberAuthenticationDataDelete(ueId); err != nil {
		logger.WebUILog.Errorf("Error deleting subscriber: %s", err)
		c.JSON(http.StatusInternalServerError, gin.H{
			errorKey:     fmt.Sprintf("Failed to delete subscriber %s", ueId),
			requestIDKey: requestID,
			messageKey:   messageRequestIDDetails,
		})
		return
	}
	logger.WebUILog.Infof("Subscriber %s deleted successfully", ueId)

	c.JSON(http.StatusNoContent, gin.H{})
}

func GetRegisteredUEContext(c *gin.Context) {
	setCorsHeader(c)

	logger.WebUILog.Infoln("Get Registered UE Context")

	webuiSelf := webui_context.WEBUI_Self()
	webuiSelf.UpdateNfProfiles()

	supi, supiExists := c.Params.Get("supi")

	// TODO: support fetching data from multiple AMFs
	if amfUris := webuiSelf.GetOamUris(models.NFTYPE_AMF); amfUris != nil {
		var requestUri string

		if supiExists {
			requestUri = fmt.Sprintf("%s/namf-oam/v1/registered-ue-context/%s", amfUris[0], supi)
		} else {
			requestUri = fmt.Sprintf("%s/namf-oam/v1/registered-ue-context", amfUris[0])
		}

		req, err := http.NewRequestWithContext(c.Request.Context(), http.MethodGet, requestUri, nil)
		if err != nil {
			logger.WebUILog.Error(err)
			c.JSON(http.StatusInternalServerError, gin.H{})
			return
		}
		resp, err := httpsClient.Do(req)
		if err != nil {
			logger.WebUILog.Error(err)
			c.JSON(http.StatusInternalServerError, gin.H{})
			return
		}
		defer resp.Body.Close()
		sendResponseToClient(c, resp)
	} else {
		c.JSON(http.StatusInternalServerError, gin.H{
			"cause": "No AMF Found",
		})
	}
}

func GetUEPDUSessionInfo(c *gin.Context) {
	setCorsHeader(c)

	logger.WebUILog.Infoln("Get UE PDU Session Info")

	webuiSelf := webui_context.WEBUI_Self()
	webuiSelf.UpdateNfProfiles()

	smContextRef, smContextRefExists := c.Params.Get("smContextRef")
	if !smContextRefExists {
		c.JSON(http.StatusBadRequest, gin.H{})
		return
	}

	// TODO: support fetching data from multiple SMF
	if smfUris := webuiSelf.GetOamUris(models.NFTYPE_SMF); smfUris != nil {
		requestUri := fmt.Sprintf("%s/nsmf-oam/v1/ue-pdu-session-info/%s", smfUris[0], smContextRef)
		req, err := http.NewRequestWithContext(c.Request.Context(), http.MethodGet, requestUri, nil)
		if err != nil {
			logger.WebUILog.Error(err)
			c.JSON(http.StatusInternalServerError, gin.H{})
			return
		}
		resp, err := httpsClient.Do(req)
		if err != nil {
			logger.WebUILog.Error(err)
			c.JSON(http.StatusInternalServerError, gin.H{})
			return
		}
		defer resp.Body.Close()

		sendResponseToClient(c, resp)
	} else {
		c.JSON(http.StatusInternalServerError, gin.H{
			"cause": "No SMF Found",
		})
	}
}
