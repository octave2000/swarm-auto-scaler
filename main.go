package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"strconv"
	"strings"
	"time"

	containertypes "github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/swarm"
	"github.com/docker/docker/client"
)

const (
	serviceName        = "my_service"
	targetCPU          = 60.0
	scaleUpThreshold   = 70.0
	scaleDownThreshold = 30.0
	minReplicas        = 1
	maxReplicas        = 20
	checkInterval      = 20 * time.Second
)

func cpuPercent(stats containertypes.StatsResponse) float64 {
	cpuDelta := float64(stats.CPUStats.CPUUsage.TotalUsage - stats.PreCPUStats.CPUUsage.TotalUsage)
	systemDelta := float64(stats.CPUStats.SystemUsage - stats.PreCPUStats.SystemUsage)

	if systemDelta == 0 || cpuDelta == 0 {
		return 0
	}

	cpuCount := onlineCPUCount(stats)

	return (cpuDelta / systemDelta) * cpuCount * 100
}

func onlineCPUCount(stats containertypes.StatsResponse) float64 {
	if stats.CPUStats.OnlineCPUs > 0 {
		return float64(stats.CPUStats.OnlineCPUs)
	}

	if len(stats.CPUStats.CPUUsage.PercpuUsage) > 0 {
		return float64(len(stats.CPUStats.CPUUsage.PercpuUsage))
	}

	return 1
}

func run(ctx context.Context, cli *client.Client) error {
	ticker := time.NewTicker(checkInterval)
	defer ticker.Stop()

	for {
		if err := scaleOnce(ctx, cli, serviceName); err != nil {
			log.Printf("scale loop error: %v", err)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func scaleOnce(ctx context.Context, cli *client.Client, svcName string) error {
	fmt.Println("Checking service:", svcName)

	serviceContainers, err := listServiceContainers(ctx, cli, svcName)
	if err != nil {
		return err
	}
	if len(serviceContainers) == 0 {
		fmt.Println("No containers found for service")
		return nil
	}

	avgCPU, err := averageCPUUsage(ctx, cli, serviceContainers)
	if err != nil {
		return err
	}
	fmt.Println("Average CPU (limit-normalized %):", avgCPU)

	service, currentReplicas, err := inspectReplicatedService(ctx, cli, svcName)
	if err != nil {
		return err
	}

	requiredReplicas := desiredReplicas(currentReplicas, avgCPU)

	switch {
	case avgCPU > scaleUpThreshold && requiredReplicas > currentReplicas:
		fmt.Println("Scaling UP:", currentReplicas, "->", requiredReplicas)
		return updateServiceReplicas(ctx, cli, service, requiredReplicas)
	case avgCPU < scaleDownThreshold && requiredReplicas < currentReplicas:
		fmt.Println("Scaling DOWN:", currentReplicas, "->", requiredReplicas)
		return updateServiceReplicas(ctx, cli, service, requiredReplicas)
	default:
		fmt.Println("No scaling needed")
		return nil
	}
}

func listServiceContainers(ctx context.Context, cli *client.Client, svcName string) ([]containertypes.Summary, error) {
	containers, err := cli.ContainerList(ctx, containertypes.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list containers: %w", err)
	}

	serviceContainers := make([]containertypes.Summary, 0, len(containers))
	for _, c := range containers {
		if c.Labels["com.docker.swarm.service.name"] == svcName {
			serviceContainers = append(serviceContainers, c)
		}
	}

	return serviceContainers, nil
}

func averageCPUUsage(ctx context.Context, cli *client.Client, containers []containertypes.Summary) (float64, error) {
	totalCPU := 0.0
	processed := 0

	for _, c := range containers {
		cpu, err := readContainerCPU(ctx, cli, c.ID)
		if err != nil {
			log.Printf("stats error for container %s: %v", c.ID, err)
			continue
		}

		totalCPU += cpu
		processed++
	}

	if processed == 0 {
		return 0, errors.New("no readable container stats")
	}

	return totalCPU / float64(processed), nil
}

func readContainerCPU(ctx context.Context, cli *client.Client, containerID string) (float64, error) {
	stats, err := cli.ContainerStats(ctx, containerID, false)
	if err != nil {
		return 0, err
	}
	defer stats.Body.Close()

	var stat containertypes.StatsResponse
	if err := json.NewDecoder(stats.Body).Decode(&stat); err != nil {
		return 0, err
	}

	rawCPUPercent := cpuPercent(stat)
	limitCores, err := containerCPULimitCores(ctx, cli, containerID, stat)
	if err != nil {
		return 0, err
	}
	if limitCores <= 0 {
		return 0, fmt.Errorf("invalid CPU limit for container %s", containerID)
	}

	usedCores := rawCPUPercent / 100.0
	return (usedCores / limitCores) * 100.0, nil
}

func containerCPULimitCores(ctx context.Context, cli *client.Client, containerID string, stats containertypes.StatsResponse) (float64, error) {
	inspect, err := cli.ContainerInspect(ctx, containerID)
	if err != nil {
		return 0, fmt.Errorf("inspect container %s: %w", containerID, err)
	}

	hostCores := onlineCPUCount(stats)
	if inspect.HostConfig == nil {
		return hostCores, nil
	}

	if inspect.HostConfig.NanoCPUs > 0 {
		return float64(inspect.HostConfig.NanoCPUs) / 1_000_000_000.0, nil
	}

	if inspect.HostConfig.CPUQuota > 0 && inspect.HostConfig.CPUPeriod > 0 {
		return float64(inspect.HostConfig.CPUQuota) / float64(inspect.HostConfig.CPUPeriod), nil
	}

	if inspect.HostConfig.CpusetCpus != "" {
		cpusetCores, err := countCPUsInSet(inspect.HostConfig.CpusetCpus)
		if err == nil && cpusetCores > 0 {
			return float64(cpusetCores), nil
		}
	}

	return hostCores, nil
}

func countCPUsInSet(set string) (int, error) {
	set = strings.TrimSpace(set)
	if set == "" {
		return 0, nil
	}

	unique := make(map[int]struct{})
	parts := strings.Split(set, ",")
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}

		if strings.Contains(part, "-") {
			bounds := strings.SplitN(part, "-", 2)
			if len(bounds) != 2 {
				return 0, fmt.Errorf("invalid cpuset range %q", part)
			}

			start, err := strconv.Atoi(strings.TrimSpace(bounds[0]))
			if err != nil {
				return 0, err
			}

			end, err := strconv.Atoi(strings.TrimSpace(bounds[1]))
			if err != nil {
				return 0, err
			}

			if end < start {
				return 0, fmt.Errorf("invalid cpuset range %q", part)
			}

			for cpu := start; cpu <= end; cpu++ {
				unique[cpu] = struct{}{}
			}
			continue
		}

		cpu, err := strconv.Atoi(part)
		if err != nil {
			return 0, err
		}
		unique[cpu] = struct{}{}
	}

	return len(unique), nil
}

func inspectReplicatedService(ctx context.Context, cli *client.Client, svcName string) (swarm.Service, int, error) {
	service, _, err := cli.ServiceInspectWithRaw(ctx, svcName, swarm.ServiceInspectOptions{})
	if err != nil {
		return swarm.Service{}, 0, fmt.Errorf("inspect service %q: %w", svcName, err)
	}

	if service.Spec.Mode.Replicated == nil || service.Spec.Mode.Replicated.Replicas == nil {
		return swarm.Service{}, 0, fmt.Errorf("service %q is not in replicated mode", svcName)
	}

	return service, int(*service.Spec.Mode.Replicated.Replicas), nil
}

func desiredReplicas(currentReplicas int, avgCPU float64) int {
	requiredReplicas := int(math.Ceil(float64(currentReplicas) * avgCPU / targetCPU))

	if requiredReplicas < minReplicas {
		requiredReplicas = minReplicas
	}

	if requiredReplicas > maxReplicas {
		requiredReplicas = maxReplicas
	}

	return requiredReplicas
}

func updateServiceReplicas(ctx context.Context, cli *client.Client, service swarm.Service, replicas int) error {
	service.Spec.Mode.Replicated.Replicas = uint64Ptr(uint64(replicas))
	_, err := cli.ServiceUpdate(ctx, service.ID, service.Version, service.Spec, swarm.ServiceUpdateOptions{})
	if err != nil {
		return fmt.Errorf("update service replicas: %w", err)
	}

	return nil
}

func main() {
	ctx := context.Background()

	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		log.Fatal(err)
	}
	defer cli.Close()

	if err := run(ctx, cli); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

func uint64Ptr(i uint64) *uint64 {
	return &i
}
