#pragma once

#include <cstdint>

#include "CryEntitySystem/IEntity.h"
#include <Network/SequenceNumber.h>
#include "Replication/HostType.h"

using TReplicatedEntityModifiers = uint16_t;
using TReplicationViewEvents = unsigned int;
using TReplicatedEntitySignature = unsigned int;
using TReplicatedEntityViewModifiers = uint8_t;
using TNetReplicationLayerFlags = unsigned int;
using TReplicatedEntitySequenceNumber = CSequenceNumber<unsigned int>;
using TTerritoryId = EntityId;
using TTerritoryIndex = uint16_t;

enum class EReplicatedEntityHandle : uint64_t
{
	Invalid = 0,
};

enum class EReplicatedEntityLookupId : uint32_t
{
	Invalid = 0,
};

enum class EContextViewState : uint8_t
{
	eCVS_Initial = 0,
	eCVS_ResetEntitySystem = 1,
	eCVS_UnloadMap = 2,
	eCVS_ChangeServer = 3,
	eCVS_ResetShard = 4,
	eCVS_LoadMap = 5,
	eCVS_Seeding = 6,
	eCVS_Populate = 7,
	eCVS_ReadyToReplicate = 8,
	eCVS_WaitForAntiCheat = 9,
	eCVS_ReplicateUniverseRoot = 10,
	eCVS_ReplicateSolarSystem = 11,
	eCVS_ReplicateUnstreamables = 12,
	eCVS_ReadyToStream = 13,
	eCVS_UnstowPlayer = 14,
	eCVS_ReplicateStreamables = 15,
	eCVS_WaitForAsyncSpawns = 16,
	eCVS_InGame = 17,
	eCVS_NUM_STATES = 18,
};

enum EReplicationViewEvent : unsigned int
{
	eRVE_Model = 1u << 0,
	eRVE_NetworkTick = 1u << 1,
	eRVE_UnstreamableBinds = 1u << 2,
	eRVE_StreamableBinds = 1u << 3,
	eRVE_ViewSync = 1u << 4,
	eRVE_RemoteMethodsAndTokens = 1u << 5,
	eRVE_NoBindCulling = 1u << 6,
	eRVE_StateSync = 1u << 7,
	eRVE_IndependentlyStreamables = 1u << 8,
	eRVE_StowFailure = 1u << 9,
	eRVE_StreamingBubble = 1u << 10,
	eRVE_GameNetMsg = 1u << 11,
};

enum class ERecvLayoutChangeResult
{
	OkUnchanged = 0,
	OkUpdated = 1,
	ErrorLayoutLocked = 2,
};

enum class EPlayerInstanceSlot : uint8_t
{
	ePIS_MainInstance = 0,
	ePIS_EntryInstance = 1,
	ePIS_COUNT = 2,
	ePIS_INVALID = 2,
};

enum class EGameNetMsgSendMode
{
	eGNMSM_CLIENT_TO_SERVER = 0,
	eGNMSM_SERVER_TO_CLIENT = 1,
	eGNMSM_SERVER_BROADCAST = 2,
};

enum class EMeshReadyState
{
	NoPlayer = 0,
	NeverAssigned = 1,
	WaitingForServer = 2,
	Ready = 3,
};

enum class EEntityUpdateBubbleLifetime
{
	EntityLifetime = 0,
	ConnectionLifetime = 1,
};

enum class EEntityUpdateBubbleMode
{
	PreCaching = 0,
	Active = 1,
};

enum class EEntityUpdateBubbleOwner
{
	PlayerOwned = 0,
	LocallyOwned = 1,
};
