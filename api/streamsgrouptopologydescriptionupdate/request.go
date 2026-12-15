package streamsgrouptopologydescriptionupdate

import (
	"bytes"
	"fmt"
	"github.com/scholzj/go-kafka-protocol/protocol"
	"io"
)

type StreamsGroupTopologyDescriptionUpdateRequest struct {
	ApiVersion          int16
	GroupId             *string                                                          // The streams group identifier. (versions: 0+)
	MemberId            *string                                                          // The ID of the streams group member sending the push. The broker validates that this member is still in the group; mismatches (including when the group itself has been deleted) are rejected with UNKNOWN_MEMBER_ID so the client treats itself as fenced and rejoins. (versions: 0+)
	TopologyEpoch       int32                                                            // The epoch of the topology being described. (versions: 0+)
	TopologyDescription *StreamsGroupTopologyDescriptionUpdateRequestTopologyDescription // The topology description. (versions: 0+)
	rawTaggedFields     *[]protocol.TaggedField
}

type StreamsGroupTopologyDescriptionUpdateRequestTopologyDescription struct {
	Subtopologies   *[]StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionSubtopologie // The subtopologies that make up this topology. (versions: 0+)
	GlobalStores    *[]StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStore  // Global state stores used by this topology. (versions: 0+)
	rawTaggedFields *[]protocol.TaggedField
}

type StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionSubtopologie struct {
	SubtopologyId   *string                                                                            // The subtopology identifier, unique within the topology. (versions: 0+)
	Nodes           *[]StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionSubtopologieNode // The processing nodes in this subtopology. (versions: 0+)
	rawTaggedFields *[]protocol.TaggedField
}

type StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionSubtopologieNode struct {
	Name            *string   // The name of this node (e.g., KSTREAM-SOURCE-0000000000). (versions: 0+)
	NodeType        int8      // The type of this node: 1=SOURCE, 2=PROCESSOR, 3=SINK. (versions: 0+)
	SourceTopics    *[]string // The source topics this node reads from. Defined only for source nodes, may be empty if source topics are dynamically determined. (versions: 0+)
	SinkTopic       *string   // The topic this node writes to. Defined only for sink nodes, may be null if sink topic is dynamically determined. (versions: 0+, nullable: 0+)
	Stores          *[]string // The state store names accessed by this node. Defined only for processor nodes. (versions: 0+)
	Successors      *[]string // The names of successor nodes in the processing graph. Predecessor relationships are reconstructed from this field. (versions: 0+)
	rawTaggedFields *[]protocol.TaggedField
}

type StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStore struct {
	Source          *StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStoreSource    // The source node providing data to the global store. (versions: 0+)
	Processor       *StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStoreProcessor // The processor node that populates the global store. (versions: 0+)
	rawTaggedFields *[]protocol.TaggedField
}

type StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStoreSource struct {
	Name            *string   // The name of this node (e.g., KSTREAM-SOURCE-0000000000). (versions: 0+)
	NodeType        int8      // The type of this node: 1=SOURCE, 2=PROCESSOR, 3=SINK. (versions: 0+)
	SourceTopics    *[]string // The source topics this node reads from. Defined only for source nodes, may be empty if source topics are dynamically determined. (versions: 0+)
	SinkTopic       *string   // The topic this node writes to. Defined only for sink nodes, may be null if sink topic is dynamically determined. (versions: 0+, nullable: 0+)
	Stores          *[]string // The state store names accessed by this node. Defined only for processor nodes. (versions: 0+)
	Successors      *[]string // The names of successor nodes in the processing graph. Predecessor relationships are reconstructed from this field. (versions: 0+)
	rawTaggedFields *[]protocol.TaggedField
}

type StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStoreProcessor struct {
	Name            *string   // The name of this node (e.g., KSTREAM-SOURCE-0000000000). (versions: 0+)
	NodeType        int8      // The type of this node: 1=SOURCE, 2=PROCESSOR, 3=SINK. (versions: 0+)
	SourceTopics    *[]string // The source topics this node reads from. Defined only for source nodes, may be empty if source topics are dynamically determined. (versions: 0+)
	SinkTopic       *string   // The topic this node writes to. Defined only for sink nodes, may be null if sink topic is dynamically determined. (versions: 0+, nullable: 0+)
	Stores          *[]string // The state store names accessed by this node. Defined only for processor nodes. (versions: 0+)
	Successors      *[]string // The names of successor nodes in the processing graph. Predecessor relationships are reconstructed from this field. (versions: 0+)
	rawTaggedFields *[]protocol.TaggedField
}

func isRequestFlexible(apiVersion int16) bool {
	return apiVersion >= 0
}

func (req *StreamsGroupTopologyDescriptionUpdateRequest) Write(w io.Writer) error {
	// GroupId (versions: 0+)
	if req.GroupId == nil {
		return fmt.Errorf("StreamsGroupTopologyDescriptionUpdateRequest.GroupId must not be nil in version %d", req.ApiVersion)
	}
	if isRequestFlexible(req.ApiVersion) {
		if err := protocol.WriteCompactString(w, *req.GroupId); err != nil {
			return err
		}
	} else {
		if err := protocol.WriteString(w, *req.GroupId); err != nil {
			return err
		}
	}

	// MemberId (versions: 0+)
	if req.MemberId == nil {
		return fmt.Errorf("StreamsGroupTopologyDescriptionUpdateRequest.MemberId must not be nil in version %d", req.ApiVersion)
	}
	if isRequestFlexible(req.ApiVersion) {
		if err := protocol.WriteCompactString(w, *req.MemberId); err != nil {
			return err
		}
	} else {
		if err := protocol.WriteString(w, *req.MemberId); err != nil {
			return err
		}
	}

	// TopologyEpoch (versions: 0+)
	if err := protocol.WriteInt32(w, req.TopologyEpoch); err != nil {
		return err
	}

	// TopologyDescription (versions: 0+)
	if req.TopologyDescription == nil {
		return fmt.Errorf("StreamsGroupTopologyDescriptionUpdateRequest.TopologyDescription must not be nil in version %d", req.ApiVersion)
	}
	if err := req.topologyDescriptionEncoder(w, *req.TopologyDescription); err != nil {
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
func (req *StreamsGroupTopologyDescriptionUpdateRequest) Read(request *protocol.Request) error {
	if request == nil || request.Body == nil {
		return fmt.Errorf("StreamsGroupTopologyDescriptionUpdateRequest.Read: request or its body is nil")
	}

	*req = StreamsGroupTopologyDescriptionUpdateRequest{}

	r := bytes.NewBuffer(request.Body.Bytes())
	req.ApiVersion = request.ApiVersion

	// GroupId (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		groupid, err := protocol.ReadCompactString(r)
		if err != nil {
			return err
		}
		req.GroupId = &groupid
	} else {
		groupid, err := protocol.ReadString(r)
		if err != nil {
			return err
		}
		req.GroupId = &groupid
	}

	// MemberId (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		memberid, err := protocol.ReadCompactString(r)
		if err != nil {
			return err
		}
		req.MemberId = &memberid
	} else {
		memberid, err := protocol.ReadString(r)
		if err != nil {
			return err
		}
		req.MemberId = &memberid
	}

	// TopologyEpoch (versions: 0+)
	topologyepoch, err := protocol.ReadInt32(r)
	if err != nil {
		return err
	}
	req.TopologyEpoch = topologyepoch

	// TopologyDescription (versions: 0+)
	topologydescription, err := req.topologyDescriptionDecoder(r)
	if err != nil {
		return err
	}
	req.TopologyDescription = &topologydescription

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

func (req *StreamsGroupTopologyDescriptionUpdateRequest) topologyDescriptionEncoder(w io.Writer, value StreamsGroupTopologyDescriptionUpdateRequestTopologyDescription) error {
	// Subtopologies (versions: 0+)
	if value.Subtopologies == nil {
		return fmt.Errorf("StreamsGroupTopologyDescriptionUpdateRequestTopologyDescription.Subtopologies must not be nil in version %d", req.ApiVersion)
	}
	if isRequestFlexible(req.ApiVersion) {
		if err := protocol.WriteNullableCompactArray(w, req.subtopologiesEncoder, value.Subtopologies); err != nil {
			return err
		}
	} else {
		if err := protocol.WriteArray(w, req.subtopologiesEncoder, *value.Subtopologies); err != nil {
			return err
		}
	}

	// GlobalStores (versions: 0+)
	if value.GlobalStores == nil {
		return fmt.Errorf("StreamsGroupTopologyDescriptionUpdateRequestTopologyDescription.GlobalStores must not be nil in version %d", req.ApiVersion)
	}
	if isRequestFlexible(req.ApiVersion) {
		if err := protocol.WriteNullableCompactArray(w, req.globalStoresEncoder, value.GlobalStores); err != nil {
			return err
		}
	} else {
		if err := protocol.WriteArray(w, req.globalStoresEncoder, *value.GlobalStores); err != nil {
			return err
		}
	}

	// Tagged fields
	if isRequestFlexible(req.ApiVersion) {
		rawTaggedFields := []protocol.TaggedField{}
		if value.rawTaggedFields != nil {
			rawTaggedFields = *value.rawTaggedFields
		}
		if err := protocol.WriteRawTaggedFields(w, rawTaggedFields); err != nil {
			return err
		}
	}

	return nil
}

func (req *StreamsGroupTopologyDescriptionUpdateRequest) topologyDescriptionDecoder(r io.Reader) (StreamsGroupTopologyDescriptionUpdateRequestTopologyDescription, error) {
	streamsgrouptopologydescriptionupdaterequesttopologydescription := StreamsGroupTopologyDescriptionUpdateRequestTopologyDescription{}

	// Subtopologies (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		subtopologies, err := protocol.ReadCompactArray(r, req.subtopologiesDecoder)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescription, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescription.Subtopologies = &subtopologies
	} else {
		subtopologies, err := protocol.ReadArray(r, req.subtopologiesDecoder)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescription, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescription.Subtopologies = &subtopologies
	}

	// GlobalStores (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		globalstores, err := protocol.ReadCompactArray(r, req.globalStoresDecoder)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescription, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescription.GlobalStores = &globalstores
	} else {
		globalstores, err := protocol.ReadArray(r, req.globalStoresDecoder)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescription, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescription.GlobalStores = &globalstores
	}

	// Tagged fields
	if isRequestFlexible(req.ApiVersion) {
		rawTaggedFields, err := protocol.ReadRawTaggedFields(r)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescription, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescription.rawTaggedFields = &rawTaggedFields
	}

	return streamsgrouptopologydescriptionupdaterequesttopologydescription, nil
}

func (req *StreamsGroupTopologyDescriptionUpdateRequest) subtopologiesEncoder(w io.Writer, value StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionSubtopologie) error {
	// SubtopologyId (versions: 0+)
	if value.SubtopologyId == nil {
		return fmt.Errorf("StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionSubtopologie.SubtopologyId must not be nil in version %d", req.ApiVersion)
	}
	if isRequestFlexible(req.ApiVersion) {
		if err := protocol.WriteCompactString(w, *value.SubtopologyId); err != nil {
			return err
		}
	} else {
		if err := protocol.WriteString(w, *value.SubtopologyId); err != nil {
			return err
		}
	}

	// Nodes (versions: 0+)
	if value.Nodes == nil {
		return fmt.Errorf("StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionSubtopologie.Nodes must not be nil in version %d", req.ApiVersion)
	}
	if isRequestFlexible(req.ApiVersion) {
		if err := protocol.WriteNullableCompactArray(w, req.nodesEncoder, value.Nodes); err != nil {
			return err
		}
	} else {
		if err := protocol.WriteArray(w, req.nodesEncoder, *value.Nodes); err != nil {
			return err
		}
	}

	// Tagged fields
	if isRequestFlexible(req.ApiVersion) {
		rawTaggedFields := []protocol.TaggedField{}
		if value.rawTaggedFields != nil {
			rawTaggedFields = *value.rawTaggedFields
		}
		if err := protocol.WriteRawTaggedFields(w, rawTaggedFields); err != nil {
			return err
		}
	}

	return nil
}

func (req *StreamsGroupTopologyDescriptionUpdateRequest) subtopologiesDecoder(r io.Reader) (StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionSubtopologie, error) {
	streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologie := StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionSubtopologie{}

	// SubtopologyId (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		subtopologyid, err := protocol.ReadCompactString(r)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologie, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologie.SubtopologyId = &subtopologyid
	} else {
		subtopologyid, err := protocol.ReadString(r)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologie, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologie.SubtopologyId = &subtopologyid
	}

	// Nodes (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		nodes, err := protocol.ReadCompactArray(r, req.nodesDecoder)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologie, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologie.Nodes = &nodes
	} else {
		nodes, err := protocol.ReadArray(r, req.nodesDecoder)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologie, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologie.Nodes = &nodes
	}

	// Tagged fields
	if isRequestFlexible(req.ApiVersion) {
		rawTaggedFields, err := protocol.ReadRawTaggedFields(r)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologie, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologie.rawTaggedFields = &rawTaggedFields
	}

	return streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologie, nil
}

func (req *StreamsGroupTopologyDescriptionUpdateRequest) nodesEncoder(w io.Writer, value StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionSubtopologieNode) error {
	// Name (versions: 0+)
	if value.Name == nil {
		return fmt.Errorf("StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionSubtopologieNode.Name must not be nil in version %d", req.ApiVersion)
	}
	if isRequestFlexible(req.ApiVersion) {
		if err := protocol.WriteCompactString(w, *value.Name); err != nil {
			return err
		}
	} else {
		if err := protocol.WriteString(w, *value.Name); err != nil {
			return err
		}
	}

	// NodeType (versions: 0+)
	if err := protocol.WriteInt8(w, value.NodeType); err != nil {
		return err
	}

	// SourceTopics (versions: 0+)
	if value.SourceTopics == nil {
		return fmt.Errorf("StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionSubtopologieNode.SourceTopics must not be nil in version %d", req.ApiVersion)
	}
	if isRequestFlexible(req.ApiVersion) {
		if err := protocol.WriteNullableCompactArray(w, protocol.WriteCompactString, value.SourceTopics); err != nil {
			return err
		}
	} else {
		if err := protocol.WriteArray(w, protocol.WriteString, *value.SourceTopics); err != nil {
			return err
		}
	}

	// SinkTopic (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		if err := protocol.WriteNullableCompactString(w, value.SinkTopic); err != nil {
			return err
		}
	} else {
		if err := protocol.WriteNullableString(w, value.SinkTopic); err != nil {
			return err
		}
	}

	// Stores (versions: 0+)
	if value.Stores == nil {
		return fmt.Errorf("StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionSubtopologieNode.Stores must not be nil in version %d", req.ApiVersion)
	}
	if isRequestFlexible(req.ApiVersion) {
		if err := protocol.WriteNullableCompactArray(w, protocol.WriteCompactString, value.Stores); err != nil {
			return err
		}
	} else {
		if err := protocol.WriteArray(w, protocol.WriteString, *value.Stores); err != nil {
			return err
		}
	}

	// Successors (versions: 0+)
	if value.Successors == nil {
		return fmt.Errorf("StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionSubtopologieNode.Successors must not be nil in version %d", req.ApiVersion)
	}
	if isRequestFlexible(req.ApiVersion) {
		if err := protocol.WriteNullableCompactArray(w, protocol.WriteCompactString, value.Successors); err != nil {
			return err
		}
	} else {
		if err := protocol.WriteArray(w, protocol.WriteString, *value.Successors); err != nil {
			return err
		}
	}

	// Tagged fields
	if isRequestFlexible(req.ApiVersion) {
		rawTaggedFields := []protocol.TaggedField{}
		if value.rawTaggedFields != nil {
			rawTaggedFields = *value.rawTaggedFields
		}
		if err := protocol.WriteRawTaggedFields(w, rawTaggedFields); err != nil {
			return err
		}
	}

	return nil
}

func (req *StreamsGroupTopologyDescriptionUpdateRequest) nodesDecoder(r io.Reader) (StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionSubtopologieNode, error) {
	streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode := StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionSubtopologieNode{}

	// Name (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		name, err := protocol.ReadCompactString(r)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode.Name = &name
	} else {
		name, err := protocol.ReadString(r)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode.Name = &name
	}

	// NodeType (versions: 0+)
	nodetype, err := protocol.ReadInt8(r)
	if err != nil {
		return streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode, err
	}
	streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode.NodeType = nodetype

	// SourceTopics (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		sourcetopics, err := protocol.ReadCompactArray(r, protocol.ReadCompactString)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode.SourceTopics = &sourcetopics
	} else {
		sourcetopics, err := protocol.ReadArray(r, protocol.ReadString)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode.SourceTopics = &sourcetopics
	}

	// SinkTopic (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		sinktopic, err := protocol.ReadNullableCompactString(r)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode.SinkTopic = sinktopic
	} else {
		sinktopic, err := protocol.ReadNullableString(r)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode.SinkTopic = sinktopic
	}

	// Stores (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		stores, err := protocol.ReadCompactArray(r, protocol.ReadCompactString)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode.Stores = &stores
	} else {
		stores, err := protocol.ReadArray(r, protocol.ReadString)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode.Stores = &stores
	}

	// Successors (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		successors, err := protocol.ReadCompactArray(r, protocol.ReadCompactString)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode.Successors = &successors
	} else {
		successors, err := protocol.ReadArray(r, protocol.ReadString)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode.Successors = &successors
	}

	// Tagged fields
	if isRequestFlexible(req.ApiVersion) {
		rawTaggedFields, err := protocol.ReadRawTaggedFields(r)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode.rawTaggedFields = &rawTaggedFields
	}

	return streamsgrouptopologydescriptionupdaterequesttopologydescriptionsubtopologienode, nil
}

func (req *StreamsGroupTopologyDescriptionUpdateRequest) globalStoresEncoder(w io.Writer, value StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStore) error {
	// Source (versions: 0+)
	if value.Source == nil {
		return fmt.Errorf("StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStore.Source must not be nil in version %d", req.ApiVersion)
	}
	if err := req.sourceEncoder(w, *value.Source); err != nil {
		return err
	}

	// Processor (versions: 0+)
	if value.Processor == nil {
		return fmt.Errorf("StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStore.Processor must not be nil in version %d", req.ApiVersion)
	}
	if err := req.processorEncoder(w, *value.Processor); err != nil {
		return err
	}

	// Tagged fields
	if isRequestFlexible(req.ApiVersion) {
		rawTaggedFields := []protocol.TaggedField{}
		if value.rawTaggedFields != nil {
			rawTaggedFields = *value.rawTaggedFields
		}
		if err := protocol.WriteRawTaggedFields(w, rawTaggedFields); err != nil {
			return err
		}
	}

	return nil
}

func (req *StreamsGroupTopologyDescriptionUpdateRequest) globalStoresDecoder(r io.Reader) (StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStore, error) {
	streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstore := StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStore{}

	// Source (versions: 0+)
	source, err := req.sourceDecoder(r)
	if err != nil {
		return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstore, err
	}
	streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstore.Source = &source

	// Processor (versions: 0+)
	processor, err := req.processorDecoder(r)
	if err != nil {
		return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstore, err
	}
	streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstore.Processor = &processor

	// Tagged fields
	if isRequestFlexible(req.ApiVersion) {
		rawTaggedFields, err := protocol.ReadRawTaggedFields(r)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstore, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstore.rawTaggedFields = &rawTaggedFields
	}

	return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstore, nil
}

func (req *StreamsGroupTopologyDescriptionUpdateRequest) sourceEncoder(w io.Writer, value StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStoreSource) error {
	// Name (versions: 0+)
	if value.Name == nil {
		return fmt.Errorf("StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStoreSource.Name must not be nil in version %d", req.ApiVersion)
	}
	if isRequestFlexible(req.ApiVersion) {
		if err := protocol.WriteCompactString(w, *value.Name); err != nil {
			return err
		}
	} else {
		if err := protocol.WriteString(w, *value.Name); err != nil {
			return err
		}
	}

	// NodeType (versions: 0+)
	if err := protocol.WriteInt8(w, value.NodeType); err != nil {
		return err
	}

	// SourceTopics (versions: 0+)
	if value.SourceTopics == nil {
		return fmt.Errorf("StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStoreSource.SourceTopics must not be nil in version %d", req.ApiVersion)
	}
	if isRequestFlexible(req.ApiVersion) {
		if err := protocol.WriteNullableCompactArray(w, protocol.WriteCompactString, value.SourceTopics); err != nil {
			return err
		}
	} else {
		if err := protocol.WriteArray(w, protocol.WriteString, *value.SourceTopics); err != nil {
			return err
		}
	}

	// SinkTopic (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		if err := protocol.WriteNullableCompactString(w, value.SinkTopic); err != nil {
			return err
		}
	} else {
		if err := protocol.WriteNullableString(w, value.SinkTopic); err != nil {
			return err
		}
	}

	// Stores (versions: 0+)
	if value.Stores == nil {
		return fmt.Errorf("StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStoreSource.Stores must not be nil in version %d", req.ApiVersion)
	}
	if isRequestFlexible(req.ApiVersion) {
		if err := protocol.WriteNullableCompactArray(w, protocol.WriteCompactString, value.Stores); err != nil {
			return err
		}
	} else {
		if err := protocol.WriteArray(w, protocol.WriteString, *value.Stores); err != nil {
			return err
		}
	}

	// Successors (versions: 0+)
	if value.Successors == nil {
		return fmt.Errorf("StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStoreSource.Successors must not be nil in version %d", req.ApiVersion)
	}
	if isRequestFlexible(req.ApiVersion) {
		if err := protocol.WriteNullableCompactArray(w, protocol.WriteCompactString, value.Successors); err != nil {
			return err
		}
	} else {
		if err := protocol.WriteArray(w, protocol.WriteString, *value.Successors); err != nil {
			return err
		}
	}

	// Tagged fields
	if isRequestFlexible(req.ApiVersion) {
		rawTaggedFields := []protocol.TaggedField{}
		if value.rawTaggedFields != nil {
			rawTaggedFields = *value.rawTaggedFields
		}
		if err := protocol.WriteRawTaggedFields(w, rawTaggedFields); err != nil {
			return err
		}
	}

	return nil
}

func (req *StreamsGroupTopologyDescriptionUpdateRequest) sourceDecoder(r io.Reader) (StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStoreSource, error) {
	streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource := StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStoreSource{}

	// Name (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		name, err := protocol.ReadCompactString(r)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource.Name = &name
	} else {
		name, err := protocol.ReadString(r)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource.Name = &name
	}

	// NodeType (versions: 0+)
	nodetype, err := protocol.ReadInt8(r)
	if err != nil {
		return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource, err
	}
	streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource.NodeType = nodetype

	// SourceTopics (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		sourcetopics, err := protocol.ReadCompactArray(r, protocol.ReadCompactString)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource.SourceTopics = &sourcetopics
	} else {
		sourcetopics, err := protocol.ReadArray(r, protocol.ReadString)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource.SourceTopics = &sourcetopics
	}

	// SinkTopic (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		sinktopic, err := protocol.ReadNullableCompactString(r)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource.SinkTopic = sinktopic
	} else {
		sinktopic, err := protocol.ReadNullableString(r)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource.SinkTopic = sinktopic
	}

	// Stores (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		stores, err := protocol.ReadCompactArray(r, protocol.ReadCompactString)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource.Stores = &stores
	} else {
		stores, err := protocol.ReadArray(r, protocol.ReadString)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource.Stores = &stores
	}

	// Successors (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		successors, err := protocol.ReadCompactArray(r, protocol.ReadCompactString)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource.Successors = &successors
	} else {
		successors, err := protocol.ReadArray(r, protocol.ReadString)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource.Successors = &successors
	}

	// Tagged fields
	if isRequestFlexible(req.ApiVersion) {
		rawTaggedFields, err := protocol.ReadRawTaggedFields(r)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource.rawTaggedFields = &rawTaggedFields
	}

	return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoresource, nil
}

func (req *StreamsGroupTopologyDescriptionUpdateRequest) processorEncoder(w io.Writer, value StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStoreProcessor) error {
	// Name (versions: 0+)
	if value.Name == nil {
		return fmt.Errorf("StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStoreProcessor.Name must not be nil in version %d", req.ApiVersion)
	}
	if isRequestFlexible(req.ApiVersion) {
		if err := protocol.WriteCompactString(w, *value.Name); err != nil {
			return err
		}
	} else {
		if err := protocol.WriteString(w, *value.Name); err != nil {
			return err
		}
	}

	// NodeType (versions: 0+)
	if err := protocol.WriteInt8(w, value.NodeType); err != nil {
		return err
	}

	// SourceTopics (versions: 0+)
	if value.SourceTopics == nil {
		return fmt.Errorf("StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStoreProcessor.SourceTopics must not be nil in version %d", req.ApiVersion)
	}
	if isRequestFlexible(req.ApiVersion) {
		if err := protocol.WriteNullableCompactArray(w, protocol.WriteCompactString, value.SourceTopics); err != nil {
			return err
		}
	} else {
		if err := protocol.WriteArray(w, protocol.WriteString, *value.SourceTopics); err != nil {
			return err
		}
	}

	// SinkTopic (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		if err := protocol.WriteNullableCompactString(w, value.SinkTopic); err != nil {
			return err
		}
	} else {
		if err := protocol.WriteNullableString(w, value.SinkTopic); err != nil {
			return err
		}
	}

	// Stores (versions: 0+)
	if value.Stores == nil {
		return fmt.Errorf("StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStoreProcessor.Stores must not be nil in version %d", req.ApiVersion)
	}
	if isRequestFlexible(req.ApiVersion) {
		if err := protocol.WriteNullableCompactArray(w, protocol.WriteCompactString, value.Stores); err != nil {
			return err
		}
	} else {
		if err := protocol.WriteArray(w, protocol.WriteString, *value.Stores); err != nil {
			return err
		}
	}

	// Successors (versions: 0+)
	if value.Successors == nil {
		return fmt.Errorf("StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStoreProcessor.Successors must not be nil in version %d", req.ApiVersion)
	}
	if isRequestFlexible(req.ApiVersion) {
		if err := protocol.WriteNullableCompactArray(w, protocol.WriteCompactString, value.Successors); err != nil {
			return err
		}
	} else {
		if err := protocol.WriteArray(w, protocol.WriteString, *value.Successors); err != nil {
			return err
		}
	}

	// Tagged fields
	if isRequestFlexible(req.ApiVersion) {
		rawTaggedFields := []protocol.TaggedField{}
		if value.rawTaggedFields != nil {
			rawTaggedFields = *value.rawTaggedFields
		}
		if err := protocol.WriteRawTaggedFields(w, rawTaggedFields); err != nil {
			return err
		}
	}

	return nil
}

func (req *StreamsGroupTopologyDescriptionUpdateRequest) processorDecoder(r io.Reader) (StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStoreProcessor, error) {
	streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor := StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStoreProcessor{}

	// Name (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		name, err := protocol.ReadCompactString(r)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor.Name = &name
	} else {
		name, err := protocol.ReadString(r)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor.Name = &name
	}

	// NodeType (versions: 0+)
	nodetype, err := protocol.ReadInt8(r)
	if err != nil {
		return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor, err
	}
	streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor.NodeType = nodetype

	// SourceTopics (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		sourcetopics, err := protocol.ReadCompactArray(r, protocol.ReadCompactString)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor.SourceTopics = &sourcetopics
	} else {
		sourcetopics, err := protocol.ReadArray(r, protocol.ReadString)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor.SourceTopics = &sourcetopics
	}

	// SinkTopic (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		sinktopic, err := protocol.ReadNullableCompactString(r)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor.SinkTopic = sinktopic
	} else {
		sinktopic, err := protocol.ReadNullableString(r)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor.SinkTopic = sinktopic
	}

	// Stores (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		stores, err := protocol.ReadCompactArray(r, protocol.ReadCompactString)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor.Stores = &stores
	} else {
		stores, err := protocol.ReadArray(r, protocol.ReadString)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor.Stores = &stores
	}

	// Successors (versions: 0+)
	if isRequestFlexible(req.ApiVersion) {
		successors, err := protocol.ReadCompactArray(r, protocol.ReadCompactString)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor.Successors = &successors
	} else {
		successors, err := protocol.ReadArray(r, protocol.ReadString)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor.Successors = &successors
	}

	// Tagged fields
	if isRequestFlexible(req.ApiVersion) {
		rawTaggedFields, err := protocol.ReadRawTaggedFields(r)
		if err != nil {
			return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor, err
		}
		streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor.rawTaggedFields = &rawTaggedFields
	}

	return streamsgrouptopologydescriptionupdaterequesttopologydescriptionglobalstoreprocessor, nil
}

//goland:noinspection GoUnhandledErrorResult
func (req *StreamsGroupTopologyDescriptionUpdateRequest) PrettyPrint() string {
	w := bytes.NewBuffer([]byte{})

	fmt.Fprintf(w, "    -> StreamsGroupTopologyDescriptionUpdateRequest:\n")

	if req.GroupId != nil {
		fmt.Fprintf(w, "        GroupId: %v\n", *req.GroupId)
	} else {
		fmt.Fprintf(w, "        GroupId: nil\n")
	}

	if req.MemberId != nil {
		fmt.Fprintf(w, "        MemberId: %v\n", *req.MemberId)
	} else {
		fmt.Fprintf(w, "        MemberId: nil\n")
	}

	fmt.Fprintf(w, "        TopologyEpoch: %v\n", req.TopologyEpoch)

	fmt.Fprintf(w, "        TopologyDescription:\n")
	if req.TopologyDescription != nil {
		fmt.Fprintf(w, "%s", req.TopologyDescription.PrettyPrint())
	} else {
		fmt.Fprintf(w, "            nil\n")
	}

	return w.String()
}

//goland:noinspection GoUnhandledErrorResult
func (value *StreamsGroupTopologyDescriptionUpdateRequestTopologyDescription) PrettyPrint() string {
	w := bytes.NewBuffer([]byte{})

	if value.Subtopologies != nil {
		fmt.Fprintf(w, "            Subtopologies:\n")
		for _, subtopologies := range *value.Subtopologies {
			fmt.Fprintf(w, "%s", subtopologies.PrettyPrint())
			fmt.Fprintf(w, "                ----------------\n")
		}
	} else {
		fmt.Fprintf(w, "            Subtopologies: nil\n")
	}

	if value.GlobalStores != nil {
		fmt.Fprintf(w, "            GlobalStores:\n")
		for _, globalstores := range *value.GlobalStores {
			fmt.Fprintf(w, "%s", globalstores.PrettyPrint())
			fmt.Fprintf(w, "                ----------------\n")
		}
	} else {
		fmt.Fprintf(w, "            GlobalStores: nil\n")
	}

	return w.String()
}

//goland:noinspection GoUnhandledErrorResult
func (value *StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionSubtopologie) PrettyPrint() string {
	w := bytes.NewBuffer([]byte{})

	if value.SubtopologyId != nil {
		fmt.Fprintf(w, "                SubtopologyId: %v\n", *value.SubtopologyId)
	} else {
		fmt.Fprintf(w, "                SubtopologyId: nil\n")
	}

	if value.Nodes != nil {
		fmt.Fprintf(w, "                Nodes:\n")
		for _, nodes := range *value.Nodes {
			fmt.Fprintf(w, "%s", nodes.PrettyPrint())
			fmt.Fprintf(w, "                    ----------------\n")
		}
	} else {
		fmt.Fprintf(w, "                Nodes: nil\n")
	}

	return w.String()
}

//goland:noinspection GoUnhandledErrorResult
func (value *StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionSubtopologieNode) PrettyPrint() string {
	w := bytes.NewBuffer([]byte{})

	if value.Name != nil {
		fmt.Fprintf(w, "                    Name: %v\n", *value.Name)
	} else {
		fmt.Fprintf(w, "                    Name: nil\n")
	}

	fmt.Fprintf(w, "                    NodeType: %v\n", value.NodeType)

	if value.SourceTopics != nil {
		fmt.Fprintf(w, "                    SourceTopics: %v\n", *value.SourceTopics)
	} else {
		fmt.Fprintf(w, "                    SourceTopics: nil\n")
	}

	if value.SinkTopic != nil {
		fmt.Fprintf(w, "                    SinkTopic: %v\n", *value.SinkTopic)
	} else {
		fmt.Fprintf(w, "                    SinkTopic: nil\n")
	}

	if value.Stores != nil {
		fmt.Fprintf(w, "                    Stores: %v\n", *value.Stores)
	} else {
		fmt.Fprintf(w, "                    Stores: nil\n")
	}

	if value.Successors != nil {
		fmt.Fprintf(w, "                    Successors: %v\n", *value.Successors)
	} else {
		fmt.Fprintf(w, "                    Successors: nil\n")
	}

	return w.String()
}

//goland:noinspection GoUnhandledErrorResult
func (value *StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStore) PrettyPrint() string {
	w := bytes.NewBuffer([]byte{})

	fmt.Fprintf(w, "                Source:\n")
	if value.Source != nil {
		fmt.Fprintf(w, "%s", value.Source.PrettyPrint())
	} else {
		fmt.Fprintf(w, "                    nil\n")
	}

	fmt.Fprintf(w, "                Processor:\n")
	if value.Processor != nil {
		fmt.Fprintf(w, "%s", value.Processor.PrettyPrint())
	} else {
		fmt.Fprintf(w, "                    nil\n")
	}

	return w.String()
}

//goland:noinspection GoUnhandledErrorResult
func (value *StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStoreSource) PrettyPrint() string {
	w := bytes.NewBuffer([]byte{})

	if value.Name != nil {
		fmt.Fprintf(w, "                    Name: %v\n", *value.Name)
	} else {
		fmt.Fprintf(w, "                    Name: nil\n")
	}

	fmt.Fprintf(w, "                    NodeType: %v\n", value.NodeType)

	if value.SourceTopics != nil {
		fmt.Fprintf(w, "                    SourceTopics: %v\n", *value.SourceTopics)
	} else {
		fmt.Fprintf(w, "                    SourceTopics: nil\n")
	}

	if value.SinkTopic != nil {
		fmt.Fprintf(w, "                    SinkTopic: %v\n", *value.SinkTopic)
	} else {
		fmt.Fprintf(w, "                    SinkTopic: nil\n")
	}

	if value.Stores != nil {
		fmt.Fprintf(w, "                    Stores: %v\n", *value.Stores)
	} else {
		fmt.Fprintf(w, "                    Stores: nil\n")
	}

	if value.Successors != nil {
		fmt.Fprintf(w, "                    Successors: %v\n", *value.Successors)
	} else {
		fmt.Fprintf(w, "                    Successors: nil\n")
	}

	return w.String()
}

//goland:noinspection GoUnhandledErrorResult
func (value *StreamsGroupTopologyDescriptionUpdateRequestTopologyDescriptionGlobalStoreProcessor) PrettyPrint() string {
	w := bytes.NewBuffer([]byte{})

	if value.Name != nil {
		fmt.Fprintf(w, "                    Name: %v\n", *value.Name)
	} else {
		fmt.Fprintf(w, "                    Name: nil\n")
	}

	fmt.Fprintf(w, "                    NodeType: %v\n", value.NodeType)

	if value.SourceTopics != nil {
		fmt.Fprintf(w, "                    SourceTopics: %v\n", *value.SourceTopics)
	} else {
		fmt.Fprintf(w, "                    SourceTopics: nil\n")
	}

	if value.SinkTopic != nil {
		fmt.Fprintf(w, "                    SinkTopic: %v\n", *value.SinkTopic)
	} else {
		fmt.Fprintf(w, "                    SinkTopic: nil\n")
	}

	if value.Stores != nil {
		fmt.Fprintf(w, "                    Stores: %v\n", *value.Stores)
	} else {
		fmt.Fprintf(w, "                    Stores: nil\n")
	}

	if value.Successors != nil {
		fmt.Fprintf(w, "                    Successors: %v\n", *value.Successors)
	} else {
		fmt.Fprintf(w, "                    Successors: nil\n")
	}

	return w.String()
}
