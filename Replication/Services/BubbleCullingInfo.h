#pragma once

#include <cstdint>
#include <immintrin.h>
#include <EASTL/vector.h>
#include <EASTL/vector_map.h>

#include "CigPODWeakPtr.h"

class CReplicatedEntity;

struct alignas(32) SBubbleCullingInfo_AVX
{
	__m256d bubble_center_zs_x;
	__m256d bubble_center_zs_y;
	__m256d bubble_center_zs_z;
	__m256d bubble_radius;
	uint32_t arrConnectionRangeStart[4];
	uint32_t arrConnectionRangeEnd[4];
	__m256i arrStreamInInstanceEntityIds[2];
	eastl::vector_map<CigPODWeakPtr<CReplicatedEntity>, eastl::vector<CigPODWeakPtr<CReplicatedEntity>>, cig::less<CigPODWeakPtr<CReplicatedEntity>>>* pDynamicObjectStreamingInfos[4];
	uint32_t nProjectedSizeCullingMask;
	uint32_t nSphereCullingMask;
};
