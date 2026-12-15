package unregistercontroller

import (
	"bytes"
	"fmt"
	"github.com/scholzj/go-kafka-protocol/protocol"
	"io"
)

type UnregisterControllerRequest struct {
	ApiVersion      int16
	ControllerId    int32 // The controller ID to unregister. (versions: 0+)
	rawTaggedFields *[]protocol.TaggedField
}

func isRequestFlexible(apiVersion int16) bool {
	return apiVersion >= 0
}

func (req *UnregisterControllerRequest) Write(w io.Writer) error {
	// ControllerId (versions: 0+)
	if err := protocol.WriteInt32(w, req.ControllerId); err != nil {
		return err
	}

	// Tagged fields
	if isRequestFlexible(req.ApiVersion) {
		rawTaggedFields := []protocol.TaggedField{}
		if req.rawTaggedFields != nil {
			rawTaggedFields = *req.rawTaggedFields
		}
		if err := protocol.WriteRawTaggedFields(w, rawTaggedFields); err != nil {
			return err
		}
	}

	return nil
}

// TODO: pass version and bytes only
func (req *UnregisterControllerRequest) Read(request *protocol.Request) error {
	if request == nil || request.Body == nil {
		return fmt.Errorf("UnregisterControllerRequest.Read: request or its body is nil")
	}

	*req = UnregisterControllerRequest{}

	r := bytes.NewBuffer(request.Body.Bytes())
	req.ApiVersion = request.ApiVersion

	// ControllerId (versions: 0+)
	controllerid, err := protocol.ReadInt32(r)
	if err != nil {
		return err
	}
	req.ControllerId = controllerid

	// Tagged fields
	if isRequestFlexible(req.ApiVersion) {
		rawTaggedFields, err := protocol.ReadRawTaggedFields(r)
		if err != nil {
			return err
		}
		req.rawTaggedFields = &rawTaggedFields
	}

	return nil
}

//goland:noinspection GoUnhandledErrorResult
func (req *UnregisterControllerRequest) PrettyPrint() string {
	w := bytes.NewBuffer([]byte{})

	fmt.Fprintf(w, "    -> UnregisterControllerRequest:\n")
	fmt.Fprintf(w, "        ControllerId: %v\n", req.ControllerId)

	return w.String()
}
