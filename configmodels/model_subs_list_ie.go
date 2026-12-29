// SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
//
// SPDX-License-Identifier: Apache-2.0
//

package configmodels

type SubsListIE struct {
	PlmnID               string `json:"plmnID"`
	UeId                 string `json:"ueId"`
	Msisdn               string `json:"msisdn,omitempty"`
	Opc                  string `json:"opc,omitempty"`
	Key                  string `json:"key,omitempty"`
	AuthenticationMethod string `json:"authenticationMethod,omitempty"`
	SequenceNumber       string `json:"sequenceNumber,omitempty"`
}
