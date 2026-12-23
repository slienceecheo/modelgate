<script setup lang="ts">
import { onMounted, ref } from 'vue'
import * as echarts from 'echarts'
import { api } from '../api'

interface Overview {
  services: number
  instances: number
  routes: number
  rateLimits: number
  openCircuits: number
  downInstances: number
  calls: number
  totalCost: string
  appliedVersion: number
  latestVersion: number
  requestCount: number
  errorCount: number
  errorRate: number
  cancelledCount: number
  qps: number
  p50Ms: number
  p95Ms: number
  p99Ms: number
}

const data = ref<Overview | null>(null)
const error = ref('')
const healthChart = ref<HTMLElement | null>(null)
const servicesChart = ref<HTMLElement | null>(null)
const services = ref<Array<{ name: string; instances: Array<{ health: string }> }>>([])

async function load() {
  try {
    data.value = await api.get<Overview>('/overview')
    services.value = await api.get('/services')
    error.value = ''
    renderCharts()
  } catch (e) {
    error.value = e instanceof Error ? e.message : String(e)
  }
}

function renderCharts() {
  if (healthChart.value) {
    const up = services.value.flatMap(s => s.instances).filter(i => i.health !== 'DOWN').length
    const down = services.value.flatMap(s => s.instances).filter(i => i.health === 'DOWN').length
    echarts.init(healthChart.value).setOption({
      tooltip: {},
      series: [{ type: 'pie', radius: ['40%', '70%'], data: [
        { name: 'healthy', value: up }, { name: 'down', value: down }] }]
    })
  }
  if (servicesChart.value) {
    echarts.init(servicesChart.value).setOption({
      tooltip: {},
      xAxis: { type: 'category', data: services.value.map(s => s.name) },
      yAxis: { type: 'value' },
      series: [{ type: 'bar', data: services.value.map(s => s.instances.length) }]
    })
  }
}

onMounted(load)
</script>

<template>
  <div>
    <el-alert v-if="error" :title="error" type="error" :closable="false"/>
    <template v-if="data">
      <el-row :gutter="12" v-if="true">
        <el-col :span="4" :key="'qps'"><el-card shadow="never"><div class="k">QPS</div><div class="v">{{ data.qps.toFixed(2) }}</div><div class="s">run average</div></el-card></el-col>
        <el-col :span="4"><el-card shadow="never"><div class="k">Error rate</div><div class="v">{{ (data.errorRate * 100).toFixed(2) }}%</div><div class="s">{{ data.errorCount }} / {{ data.requestCount }}<span v-if="data.cancelledCount"> · {{ data.cancelledCount }} cancelled</span></div></el-card></el-col>
        <el-col :span="4"><el-card shadow="never"><div class="k">P95</div><div class="v">{{ data.p95Ms.toFixed(1) }} ms</div><div class="s">p50 {{ data.p50Ms.toFixed(1) }} · p99 {{ data.p99Ms.toFixed(1) }}</div></el-card></el-col>
        <el-col :span="4"><el-card shadow="never"><div class="k">Active instances</div><div class="v">{{ data.instances - data.downInstances }}</div><div class="s">{{ data.downInstances }} down</div></el-card></el-col>
        <el-col :span="4"><el-card shadow="never"><div class="k">Open circuits</div><div class="v">{{ data.openCircuits }}</div><div class="s">of {{ data.instances }}</div></el-card></el-col>
        <el-col :span="4"><el-card shadow="never"><div class="k">Calls</div><div class="v">{{ data.calls }}</div><div class="s">cost {{ data.totalCost }}</div></el-card></el-col>
      </el-row>

      <el-row :gutter="12" style="margin-top: 12px">
        <el-col :span="8"><el-card shadow="never"><div class="k">Services</div><div class="v">{{ data.services }}</div></el-card></el-col>
        <el-col :span="8"><el-card shadow="never"><div class="k">Routes</div><div class="v">{{ data.routes }}</div></el-card></el-col>
        <el-col :span="8"><el-card shadow="never"><div class="k">Rate limit rules</div><div class="v">{{ data.rateLimits }}</div></el-card></el-col>
      </el-row>

      <el-row :gutter="12" style="margin-top: 12px">
        <el-col :span="12"><el-card shadow="never" header="Instance health">
          <div ref="healthChart" style="height: 240px"></div>
        </el-card></el-col>
        <el-col :span="12"><el-card shadow="never" header="Instances per service">
          <div ref="servicesChart" style="height: 240px"></div>
        </el-card></el-col>
      </el-row>

      <div class="foot">
        applied config version <b>{{ data.appliedVersion }}</b> · latest <b>{{ data.latestVersion }}</b>
      </div>
    </template>
  </div>
</template>

<style scoped>
.k { font-size: 12px; color: #6b7280; }
.v { font-size: 22px; font-weight: 700; color: #111827; margin-top: 4px; }
.s { font-size: 11px; color: #9ca3af; margin-top: 2px; }
.foot { margin-top: 14px; font-size: 12px; color: #6b7280; }
</style>
