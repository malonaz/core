// Package pin pins images and env vars into rendered Kubernetes manifests, as kustomize's `images`
// and patches would, without a kustomization.
package pin

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strings"

	"gopkg.in/yaml.v3"
)

// Image replaces every container image named Name, in any document, with Reference.
type Image struct {
	// Name of the image, without tag or digest, e.g. `onikisu`.
	Name string
	// Reference it is replaced with, e.g. `<repository>@sha256:...`.
	Reference string
}

// Env sets an env var of a workload's container.
type Env struct {
	// Kind of the workload, e.g. `Deployment`.
	Kind string
	// Namespace of the workload.
	Namespace string
	// Name of the workload.
	Name string
	// Container of the workload.
	Container string
	// Env var set.
	Env string
	// Value of the env var.
	Value string
}

// Kinds maps a Workload's `<kind>/<name>` kind to its manifest kind.
var Kinds = map[string]string{
	"deployment":  "Deployment",
	"daemonset":   "DaemonSet",
	"statefulset": "StatefulSet",
}

// Pin returns the multi-document manifests with the images and env vars pinned. Every image and env
// var must match a container.
func Pin(manifests []byte, images []Image, envs []Env) ([]byte, error) {
	var documents []*yaml.Node
	decoder := yaml.NewDecoder(bytes.NewReader(manifests))
	for {
		document := &yaml.Node{}
		err := decoder.Decode(document)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("decoding manifests: %w", err)
		}
		if len(document.Content) == 0 || document.Content[0].Kind != yaml.MappingNode {
			continue
		}
		documents = append(documents, document)
	}

	imageNameToImage := map[string]Image{}
	imageNameToMatched := map[string]bool{}
	for _, image := range images {
		imageNameToImage[image.Name] = image
	}
	for _, document := range documents {
		pinImages(document.Content[0], imageNameToImage, imageNameToMatched)
	}
	for _, image := range images {
		if !imageNameToMatched[image.Name] {
			return nil, fmt.Errorf("no container runs image %s", image.Name)
		}
	}

	for _, env := range envs {
		if err := pinEnv(documents, env); err != nil {
			return nil, err
		}
	}

	var output bytes.Buffer
	encoder := yaml.NewEncoder(&output)
	encoder.SetIndent(2)
	for _, document := range documents {
		if err := encoder.Encode(document); err != nil {
			return nil, err
		}
	}
	if err := encoder.Close(); err != nil {
		return nil, err
	}
	return output.Bytes(), nil
}

// pinImages walks the node, replacing the image of every container or init container it pins.
func pinImages(node *yaml.Node, imageNameToImage map[string]Image, imageNameToMatched map[string]bool) {
	switch node.Kind {
	case yaml.MappingNode:
		for i := 0; i+1 < len(node.Content); i += 2 {
			key, value := node.Content[i], node.Content[i+1]
			if (key.Value == "containers" || key.Value == "initContainers") && value.Kind == yaml.SequenceNode {
				for _, container := range value.Content {
					imageNode := get(container, "image")
					if imageNode == nil {
						continue
					}
					image, ok := imageNameToImage[imageName(imageNode.Value)]
					if !ok {
						continue
					}
					imageNode.Value = image.Reference
					imageNameToMatched[image.Name] = true
				}
				continue
			}
			pinImages(value, imageNameToImage, imageNameToMatched)
		}
	case yaml.SequenceNode:
		for _, child := range node.Content {
			pinImages(child, imageNameToImage, imageNameToMatched)
		}
	}
}

// imageName strips an image reference's digest and tag.
func imageName(reference string) string {
	name, _, _ := strings.Cut(reference, "@")
	// A colon after the last slash starts a tag; one before it is a registry's port.
	if i := strings.LastIndex(name, ":"); i > strings.LastIndex(name, "/") {
		name = name[:i]
	}
	return name
}

// pinEnv sets the env var on its workload's container.
func pinEnv(documents []*yaml.Node, env Env) error {
	label := fmt.Sprintf("%s %s/%s", env.Kind, env.Namespace, env.Name)
	for _, document := range documents {
		root := document.Content[0]
		metadata := get(root, "metadata")
		if value(root, "kind") != env.Kind || value(metadata, "name") != env.Name || value(metadata, "namespace") != env.Namespace {
			continue
		}
		containers := get(get(get(get(root, "spec"), "template"), "spec"), "containers")
		if containers == nil {
			return fmt.Errorf("%s: no containers", label)
		}
		for _, container := range containers.Content {
			if value(container, "name") != env.Container {
				continue
			}
			setEnv(container, env.Env, env.Value)
			return nil
		}
		return fmt.Errorf("%s: no container %s", label, env.Container)
	}
	return fmt.Errorf("no %s", label)
}

// setEnv sets the container's env var, replacing any value or valueFrom it had.
func setEnv(container *yaml.Node, name, envValue string) {
	envs := get(container, "env")
	if envs == nil {
		envs = &yaml.Node{Kind: yaml.SequenceNode}
		container.Content = append(container.Content, scalar("env"), envs)
	}
	entry := &yaml.Node{Kind: yaml.MappingNode, Content: []*yaml.Node{scalar("name"), scalar(name), scalar("value"), scalar(envValue)}}
	for i, existing := range envs.Content {
		if value(existing, "name") == name {
			envs.Content[i] = entry
			return
		}
	}
	envs.Content = append(envs.Content, entry)
}

// get returns the value of a mapping's key, or nil.
func get(node *yaml.Node, key string) *yaml.Node {
	if node == nil || node.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		if node.Content[i].Value == key {
			return node.Content[i+1]
		}
	}
	return nil
}

// value returns the scalar value of a mapping's key, or "".
func value(node *yaml.Node, key string) string {
	child := get(node, key)
	if child == nil || child.Kind != yaml.ScalarNode {
		return ""
	}
	return child.Value
}

// scalar returns a string node.
func scalar(value string) *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: value}
}
