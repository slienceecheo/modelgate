<script setup lang="ts">
import { onMounted, ref } from 'vue'
import { api } from '../api'

interface Instance {
  name: string
  baseUrl: string
  modelName: string
  weight: number
  enabled: boolean
  health: string
  circuitState: string
}

interface Service {
  name: string
  adapterType: string
  loadBalancer: string
  enabled: boolean
  instances: Instance[]
}

const rows = ref<Service[]>([])
const error = ref('')

onMounted(async () => {
  try {
    rows.value = await api.get<Service[]>('/services')
  } catch (e) {
    error.value = e instanceof Error ? e.message : String(e)
  }
})
</script>

<template>
  <div>
    <el-alert v-if="error" :title="error" type="error" :closable="false"/>
    <el-table :data="rows" row-key="name" border>
      <el-table-column type="expand">
        <template #default="{ row }">
          <el-table :data="row.instances" border size="small">
            <el-table-column prop="name" label="Instance" width="150"/>
            <el-table-column prop="baseUrl" label="Base URL"/>
            <el-table-column prop="modelName" label="Model" width="160"/>
            <el-table-column prop="weight" label="Weight" width="80"/>
            <el-table-column label="Health" width="110">
              <template #default="{ row: inst }">
                <el-tag :type="inst.health === 'DOWN' ? 'danger' : (inst.health === 'UP' ? 'success' : 'info')">
                  {{ inst.health }}
                </el-tag>
              </template>
            </el-table-column>
            <el-table-column label="Circuit" width="120">
              <template #default="{ row: inst }">
                <el-tag :type="inst.circuitState === 'OPEN' ? 'danger' : (inst.circuitState === 'HALF_OPEN' ? 'warning' : 'success')">
                  {{ inst.circuitState }}
                </el-tag>
              </template>
            </el-table-column>
          </el-table>
        </template>
      </el-table-column>
      <el-table-column prop="name" label="Service" width="180"/>
      <el-table-column prop="adapterType" label="Protocol" width="120"/>
      <el-table-column prop="loadBalancer" label="Balancer" width="140"/>
      <el-table-column label="Enabled" width="90">
        <template #default="{ row }">{{ row.enabled ? 'yes' : 'no' }}</template>
      </el-table-column>
      <el-table-column label="Instances" width="100">
        <template #default="{ row }">{{ row.instances.length }}</template>
      </el-table-column>
    </el-table>
  </div>
</template>
