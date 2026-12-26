/^    app\.kubernetes\.io\/instance: {{ \.Release\.Name }}$/a\
    {{- if .Values.rbac.viewer.aggregateToView }}\
    rbac.authorization.k8s.io/aggregate-to-view: "true"\
    {{- end }}
