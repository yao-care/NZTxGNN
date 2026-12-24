---
layout: default
title: Deferiprone
parent: Model Prediction Only (L5)
nav_order: 139
evidence_level: L5
indication_count: 8
monitor_inn: "DEFERIPRONE"
predicted_indications: ["hepatic porphyria", "hepatopulmonary syndrome", "idiopathic copper-associated cirrhosis", "hepatoportal sclerosis", "primitive portal vein thrombosis", "early-onset familial noncirrhotic portal hypertension", "pyruvate kinase deficiency of red cells", "pyropoikilocytosis, hereditary"]
last_modified_at: 2026-11-19
description: "Deferiprone: predicted new indication hepatic porphyria (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Deferiprone
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **8** 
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

## Deferiprone: oral iron chelator → hepatic porphyria
{: .text-alpha }

## One-Sentence Summary

Deferiprone is an oral iron chelator. The TxGNN model predicts it may be useful for **hepatic porphyria**, with **0 registered clinical trials** and **2 preclinical or indirect publications** currently supporting this direction. This is an early-stage research question rather than an established use.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | hepatic porphyria |
| TxGNN Prediction Score | 0.9920 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for deferiprone: "Deferiprone is a chelating agent with an affinity for ferric ions (iron III). Deferiprone binds with ferric ions to form neutral 3:1 (deferiprone:iron) complexes that are stable at physiological pH." ([DailyMed: Ferriprox (deferiprone) prescribing information, Chiesi USA, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=946718ff-df43-1baa-74d1-e5bcfbe8ad86), label version 2026-01-28; accessed 2026-11-19.) Based on what is known, deferiprone is an oral iron chelator, meaning it binds iron and helps the body remove it.

In some porphyrias, iron plays a part in the disease process. In porphyria cutanea tarda, excess liver iron inhibits an enzyme (uroporphyrinogen decarboxylase), which leads to porphyrin build-up. Reducing iron can therefore lower porphyrin accumulation. This is the plausible link between an iron chelator and hepatic porphyria.

The supporting studies are limited:
- A 2007 mouse study of porphyria cutanea tarda compared deferiprone with iron-deficient diets for their effect on uroporphyrin build-up in the liver.
- A 2020 study in congenital erythropoietic porphyria, a different porphyria subtype, reported that iron chelation improved haemolytic anaemia and skin photosensitivity.

Neither study directly examines hepatic porphyria in people, so the evidence is classed as L5 (no study directly addresses this disease in humans, and the available work concerns related conditions or animal models).

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [32678895](https://pubmed.ncbi.nlm.nih.gov/32678895/) | 2020 | Preclinical / case-level | Blood | Iron chelation improved haemolytic anaemia and skin photosensitivity in congenital erythropoietic porphyria (a different porphyria subtype) |
| [17854053](https://pubmed.ncbi.nlm.nih.gov/17854053/) | 2007 | Animal study (mouse) | Hepatology | Oral iron chelator (deferiprone) versus iron-deficient diets compared for effect on liver uroporphyrin accumulation in a porphyria cutanea tarda model |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2369524 | Ferriprox | Deferiprone | Oral liq 100 mg per 1 ml | Yes |
| 2369532 | Ferriprox | Deferiprone | Tab 500 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-deferiprone-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for deferiprone. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Peak serum concentrations of deferiprone occur approximately 2 hours after a single dose of FERRIPROX Tablets (twice a day) in fasted healthy subjects." |
| Distribution | "The apparent mean ± SD volume of distribution (V/F) of deferiprone was 97 ± 28 L following oral administration of a 1,000 mg dose of FERRIPROX Tablets (twice a day) with food." |
| Elimination | "The mean ± SD elimination half-life of deferiprone is 1.8 ± 0.3 hours following the administration of FERRIPROX Tablets (twice a day)." |
| Metabolism | "Deferiprone is metabolized primarily by UGT1A6. The major metabolite of deferiprone is the 3- O -glucuronide, which lacks iron- binding capability." |
| Excretion | "Following oral administration, 75% to 90% of the administered dose was recovered in urine (primarily as metabolite) in the first 24 hours. FERRIPROX Tablets (three times a day), 1,000 mg The mean C max and AUC of deferiprone was 20 mcg/mL and 50 mcg∙h/mL, respectively, in healthy subjects." |

Source: [DailyMed: Ferriprox (deferiprone) prescribing information, Chiesi USA, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=946718ff-df43-1baa-74d1-e5bcfbe8ad86), label version 2026-01-28; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-deferiprone-1 -->

## Safety Considerations

- **Drug Interactions**: 100 interactions were found in total. The ones listed are all of moderate level and involve polyvalent metal-containing products, which may bind deferiprone, an iron chelator:
  - Calcium salts (phosphate, acetate, carbonate, citrate, glubionate, gluconate, lactate)
  - Magnesium salts and products (oxide, carbonate, chloride, citrate, gluconate, hydroxide, sulfate, magaldrate)
  - Aluminium hydroxide, attapulgite, kaolin, sucralfate
  - Iron

Please refer to the package insert for warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The TxGNN score is high (0.9920), but no clinical trials exist and the only studies are a mouse model and a different porphyria subtype. There is no direct evidence in hepatic porphyria, so this stays a research question for now.

**To proceed, the following is needed:**
- Studies that directly test iron chelation in hepatic porphyria, starting with the specific subtypes where iron is known to drive the disease
- Detailed mechanism of action data
- Package insert warnings and contraindications, including a review of the interactions with metal-containing products

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Ferriprox (deferiprone) prescribing information, Chiesi USA, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=946718ff-df43-1baa-74d1-e5bcfbe8ad86) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Ferriprox (deferiprone) prescribing information, Chiesi USA, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=946718ff-df43-1baa-74d1-e5bcfbe8ad86) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

