---
layout: default
title: Albendazole
parent: Model Prediction Only (L5)
nav_order: 24
evidence_level: L5
indication_count: 1
monitor_inn: "ALBENDAZOLE"
predicted_indications: ["coenurosis"]
last_modified_at: 2026-11-19
description: "Albendazole: predicted new indication Coenurosis (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Albendazole
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **1** 
{: .fs-6 .fw-300 }

---

## Table of Contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

<div id="pharmacist" markdown="1">

## Pharmacist Assessment Report

</div>

## Albendazole: Coenurosis
{: .text-alpha }

## One-Sentence Summary

Albendazole is an anthelmintic medicine. The TxGNN model predicts it may be useful for **coenurosis**, a rare infection caused by tapeworm larvae. No study in the compiled data looks at coenurosis directly: the 9 clinical trials and 20 publications are about neurocysticercosis, a related tapeworm larval infection.

<!-- review:begin nz-lic-20261201s-albendazole-1 -->

> **Review correction (2026-12-01)**: Originally stated: "Albendazole is an anthelmintic medicine marketed in New Zealand." Removed fixed Schedule counts or status (review 2026-12-01): they change with the weekly Pharmac Schedule data. The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261201s-albendazole-1 -->

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Coenurosis |
| TxGNN Prediction Score | 0.9983 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action and Microbiology sections of the US FDA-approved prescribing information for albendazole: "ALBENZA (albendazole) is a synthetic, antihelminthic drug of the class benzimidazole. […] ALBENZA binds to the colchicine-sensitive site of β-tubulin inhibiting their polymerization into microtubules. The decrease in microtubules in the intestinal cells of the parasites decreases their absorptive function, especially the uptake of glucose by the adult and larval forms of the parasites, and also depletes glycogen storage." ([DailyMed: Albenza (albendazole) prescribing information, Amneal Pharmaceuticals LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1977a867-0ee1-44c0-8da3-fe59c48699f5), label version 2019-09-23; accessed 2026-11-19.) Albendazole belongs to the benzimidazole anthelmintic class, which is generally understood to act by blocking beta-tubulin in parasites. This is plausibly active against tapeworm larvae.

Coenurosis is caused by the larval stage (coenurus) of *Taenia multiceps* and related Taenia species. It is biologically close to cysticercosis, which is caused by the larvae of *Taenia solium*. The trials and reviews in the data concern neurocysticercosis, so they show how albendazole behaves in a related larval tapeworm disease, not in coenurosis.

The high TxGNN score probably reflects this closeness between the two diseases. Human coenurosis is rare, and none of the supplied studies addresses it. The prediction is therefore a hypothesis, not a demonstrated benefit.

## Clinical Trial Evidence

None of these trials studies coenurosis. All concern neurocysticercosis and are indirect evidence only.

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT02243644](https://clinicaltrials.gov/study/NCT02243644) | Phase 3 | Completed | 97 | Two durations of albendazole in neurocysticercosis with ≤5 brain lesions, assessed at 6 months |
| [NCT00441285](https://clinicaltrials.gov/study/NCT00441285) | Phase 2/3 | Completed | 156 | Praziquantel plus albendazole combination in neurocysticercosis: safety and efficacy |
| [NCT02947581](https://clinicaltrials.gov/study/NCT02947581) | Phase 3 | Terminated | 107 | Albendazole plus praziquantel versus albendazole alone in subarachnoid cysticercosis |
| [NCT00283699](https://clinicaltrials.gov/study/NCT00283699) | Phase 3 | Completed | 178 | Albendazole versus symptomatic treatment in neurocysticercosis |
| [NCT00004403](https://clinicaltrials.gov/study/NCT00004403) | N/A | Completed | 120 | Albendazole in epilepsy due to neurocysticercosis |
| [NCT00290823](https://clinicaltrials.gov/study/NCT00290823) | Phase 3 | Completed | 110 | Corticosteroid dosing in intraparenchymal neurocysticercosis (the steroid dose was the variable studied) |
| [NCT00133458](https://clinicaltrials.gov/study/NCT00133458) | Phase 3 | Withdrawn | 0 | One versus two months of albendazole in subarachnoid cysticercosis; withdrawn, no data |
| [NCT06376396](https://clinicaltrials.gov/study/NCT06376396) | Phase 4 | Not yet recruiting | 300 | Praziquantel plus albendazole versus albendazole alone in parenchymal neurocysticercosis |
| [NCT06565507](https://clinicaltrials.gov/study/NCT06565507) | Phase 2/3 | Not yet recruiting | 544 | Oxfendazole regimens in mild parenchymal brain cysticercosis (a different drug) |

## Literature Evidence

The literature is mainly reviews of neurocysticercosis. None addresses coenurosis.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [30366559](https://pubmed.ncbi.nlm.nih.gov/30366559/) | 2018 | Review | Neurologic Clinics | Neurocysticercosis presentations, diagnosis and treatment by lesion type |
| [24365429](https://pubmed.ncbi.nlm.nih.gov/24365429/) | 2014 | Review | Handbook of Clinical Neurology | Neurocysticercosis as a leading cause of acquired epilepsy worldwide |
| [23829921](https://pubmed.ncbi.nlm.nih.gov/23829921/) | 2013 | Review | Handbook of Clinical Neurology | Cysticercosis epidemiology and nervous-system involvement |
| [32129220](https://pubmed.ncbi.nlm.nih.gov/32129220/) | 2020 | Review | Saudi J Kidney Dis Transpl | Neurocysticercosis overview: sources, manifestations and diagnosis |
| [15853623](https://pubmed.ncbi.nlm.nih.gov/15853623/) | 2004 | Review | Expert Rev Neurother | Albendazole is the medicine of choice for neurocysticercosis; may help in subarachnoid racemose forms |
| [28233725](https://pubmed.ncbi.nlm.nih.gov/28233725/) | 2017 | Case report/Review | J Infect Public Health | Racemose neurocysticercosis in a 12-year-old boy |
| [22702323](https://pubmed.ncbi.nlm.nih.gov/22702323/) | 2012 | Review | Expert Rev Anti Infect Ther | Solitary cysticercus granuloma, the commonest form in India and south-east Asia |
| [1894783](https://pubmed.ncbi.nlm.nih.gov/1894783/) | 1991 | Case report/Review | J Am Acad Dermatol | Subcutaneous cysticercosis; treatment options include surgery, praziquantel and albendazole |
| [29884714](https://pubmed.ncbi.nlm.nih.gov/29884714/) | 2018 | Case report | BMJ Case Reports | Orbital cysticercosis case |
| [28929415](https://pubmed.ncbi.nlm.nih.gov/28929415/) | 2019 | Review | Indian J Pediatr | Neurocysticercosis in children |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2429977 | Eskazole | Albendazole | Tab 400 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

- **Drug Interactions**: 96 interactions were recorded. Examples at moderate level include aprepitant, cobicistat, deferasirox, fostamatinib, alemtuzumab, amprenavir, anagrelide, apalutamide, bendamustine, bexarotene, binimetinib, boceprevir and bosentan. Minor-level examples include cimetidine, dexamethasone, lidocaine and armodafinil.

Please refer to the package insert for warnings and contraindications, which were not available in the data compiled for this report.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
No trial or publication in the data studies coenurosis itself. All evidence is for neurocysticercosis, so the high TxGNN score (0.9983) is not backed by direct evidence and the evidence level is L5.

**To proceed, the following is needed:**
- Studies or case series of albendazole specifically in coenurosis
- Mechanism-of-action data for albendazole
- Medsafe package insert warnings and contraindications
- A safety review that takes the interaction list into account

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Detailed mechanism-of-action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Albenza (albendazole) prescribing information, Amneal Pharmaceuticals LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1977a867-0ee1-44c0-8da3-fe59c48699f5) |
| 2026-12-01 | "…marketed in New Zealand" → no market status | Corrected | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

