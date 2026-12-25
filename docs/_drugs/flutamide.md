---
layout: default
title: Flutamide
parent: Model Prediction Only (L5)
nav_order: 210
evidence_level: L5
indication_count: 8
last_modified_at: 2026-11-24
monitor_inn: "FLUTAMIDE"
predicted_indications: ["fibroma of prostate", "Brenner tumor", "benign reproductive system neoplasm", "prostate leiomyoma", "benign prostate phyllodes tumor", "HIV infectious disease", "feline acquired immunodeficiency syndrome", "simian immunodeficiency virus infection"]
description: "Flutamide: predicted new indication Fibroma of prostate (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Flutamide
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

## Flutamide: Fibroma of prostate
{: .text-alpha }

## One-Sentence Summary

Flutamide is a nonsteroidal androgen receptor antagonist, originally used to treat prostate cancer.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Fibroma of prostate |
| TxGNN Prediction Score | 0.9998 |
| Evidence Level | L5 (for the top-ranked prediction) |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of flutamide as: Androgen Receptor antagonist ([ChEMBL CHEMBL806 (flutamide): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL806), CC BY-SA 3.0; accessed 2026-11-20.) Based on known pharmacology, flutamide is a nonsteroidal androgen receptor antagonist. It blocks the effect of androgens on target tissues and has long been used in prostate cancer, often together with LHRH agonists.

No trial or publication supports it as a distinct repurposing indication.

Other predictions in the top 10 fall into three groups:
- **Prostate-related tissue disorders** (fibroma of prostate, prostate leiomyoma, benign prostate phyllodes tumor): androgen blockade could plausibly act on hormone-dependent prostatic tissue, but there is no clinical or literature evidence.
- **Unrelated diseases** (Brenner tumor, HIV infectious disease, feline acquired immunodeficiency syndrome, simian immunodeficiency virus infection): there is no plausible mechanistic link, and these appear to be TxGNN model (deep learning) artefacts.
- **Broader categories** ("benign reproductive system neoplasm" and "male reproductive organ cancer"): these are the only predictions with any evidence. They are summarised below because they are the most informative for decision-making.

---

## Clinical Trial Evidence

The table lists the most relevant ones. Many of these are androgen-deprivation trials in prostate cancer in which flutamide's specific role is not confirmed in the data compiled for this report.

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT00006214](https://clinicaltrials.gov/study/NCT00006214) | Phase 2 | Completed | 63 | Flutamide as chemoprevention in men with prostatic intraepithelial neoplasia (directly tests the drug) |
| [NCT06601205](https://clinicaltrials.gov/study/NCT06601205) | Phase 2/3 | Completed | 125 | Pre-surgical window-of-opportunity trial: finasteride vs low-dose flutamide vs placebo in prostate cancer |
| [NCT02918968](https://clinicaltrials.gov/study/NCT02918968) | Phase 4 | Completed | 206 | Enzalutamide vs flutamide (with ADT) in castration-resistant prostate cancer after failure of bicalutamide |
| [NCT00450463](https://clinicaltrials.gov/study/NCT00450463) | Phase 2 | Completed | 64 | PROSTVAC vaccine plus flutamide vs flutamide alone in non-metastatic androgen-insensitive prostate cancer |
| [NCT00002881](https://clinicaltrials.gov/study/NCT00002881) | Phase 3 | Completed | N/A | Orchiectomy/LHRH analogue + flutamide with or without suramin and hydrocortisone in metastatic prostate cancer |
| [NCT00003323](https://clinicaltrials.gov/study/NCT00003323) | Phase 2 | Completed | 101 | Flutamide plus finasteride (potency-sparing hormonal therapy) for rising PSA after radiation or prostatectomy |
| [NCT00003645](https://clinicaltrials.gov/study/NCT00003645) | Phase 3 | Terminated | 64 | Adjuvant leuprolide plus flutamide vs no further therapy in high-risk surgically treated prostate cancer |
| [NCT00104741](https://clinicaltrials.gov/study/NCT00104741) | Phase 3 | Completed | 378 | Triptorelin and flutamide with radiotherapy in intermediate-prognosis localized prostate cancer |
| [NCT00002597](https://clinicaltrials.gov/study/NCT00002597) | Phase 3 | Completed | 2028 | Radiation therapy with or without antiandrogen therapy (flutamide, goserelin, leuprolide) in locally confined prostate cancer |
| [NCT03507608](https://clinicaltrials.gov/study/NCT03507608) | Early Phase 1 | Completed | 25 | Single pulsed-dose flutamide to create DNA double-strand breaks in prostate cancer patients on androgen suppression and brachytherapy |

---

## Literature Evidence

There is no literature for the top-ranked prediction. The table below draws on the broader categories "male reproductive organ cancer" and "benign reproductive system neoplasm".

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [8252497](https://pubmed.ncbi.nlm.nih.gov/8252497/) | 1993 | Review | Cancer | Mechanism of action and pure antiandrogenic properties of flutamide; maximal prostate inhibition when combined with an LHRH agonist |
| [3071951](https://pubmed.ncbi.nlm.nih.gov/3071951/) | 1988 | Review | Am J Clin Oncol | Rationale for combining a nonsteroidal antiandrogen with LHRH agonists in prostate cancer |
| [1722793](https://pubmed.ncbi.nlm.nih.gov/1722793/) | 1991 | Clinical study | J Androl | Prostate volume, PSA and testosterone response to flutamide in men with benign prostatic hyperplasia (double-blind randomized trial setting) |
| [1989458](https://pubmed.ncbi.nlm.nih.gov/1989458/) | 1991 | Clinical/histopathology | Am J Surg Pathol | LHRH agonist plus flutamide caused marked atrophy of benign prostate glands in 23 prostatectomy specimens |
| [24950779](https://pubmed.ncbi.nlm.nih.gov/24950779/) | 2014 | Preclinical and Phase 2 | Cancer Prev Res | Flutamide and tissue biomarkers in women at high risk for ovarian cancer |
| [8146068](https://pubmed.ncbi.nlm.nih.gov/8146068/) | 1994 | Preclinical | The Prostate | Early flutamide exposure delayed tumour appearance and slowed growth in a rat prostatic tumour model |
| [16540588](https://pubmed.ncbi.nlm.nih.gov/16540588/) | 2006 | In vitro | Drug Metab Dispos | Flutamide metabolism across species; toxic metabolites proposed as a cause of hepatic dysfunction |
| [10209490](https://pubmed.ncbi.nlm.nih.gov/10209490/) | 1998 | Histopathology | J Pathol | Long-term combined androgen blockade (LHRH agonist plus flutamide) leads to marked regression of the prostate |
| [7526970](https://pubmed.ncbi.nlm.nih.gov/7526970/) | 1994 | Histopathology | Cancer | Morphologic changes after preoperative estramustine or flutamide in localized prostate cancer |
| [20541672](https://pubmed.ncbi.nlm.nih.gov/20541672/) | 2010 | Review | Prog Brain Res | Hormonal therapy of prostate cancer and the case for optimal androgen blockade |

---

## New Zealand Market Information

Approved indication text is not available for either product.

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 259985 | Flutamin | Flutamide | Tab 250 mg | Yes |
| 2612232 | Prostacur | Flutamide | Tab 250 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-lsmpc-20261225-flutamide-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Flutamin, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> For the palliative treatment of advanced prostatic cancer in previously untreated patients or those who have not responded or who have become refractory to hormonal manipulation.
> As a component of the treatment used in the management of locally advanced prostatic carcinoma.

Source: [Flutamin — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/f/Flutamintab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 259985; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-flutamide-1 -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Targeted/hormonal therapy (nonsteroidal antiandrogen), not a conventional cytotoxic |
| Myelosuppression Risk | Please refer to the package insert warnings and precautions |
| Emetogenicity Classification | Please refer to the package insert warnings and precautions |
| Monitoring Items | Liver function tests (hepatotoxicity is a known concern with flutamide); please also refer to the package insert |
| Handling Protection | Please refer to the package insert warnings and precautions |

---

<!-- review:begin nz-pk-20261224-flutamide-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for flutamide. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Analysis of plasma, urine, and feces following a single oral 200 mg dose of tritium-labeled Eulexin ® to human volunteers showed that the drug is rapidly and completely absorbed. Following a single 250 mg oral dose to normal adult volunteers, the biologically active alpha-hydroxylated metabolite reaches maximum plasma concentrations in about 2 hours, indicating that it is rapidly formed from flutamide." |
| Distribution | "In male rats administered an oral 5 mg/kg dose of 14 C-flutamide neither flutamide nor any of its metabolites is preferentially accumulated in any tissue except the prostate. Total drug levels were highest 6 hours after drug administration in all tissues." |
| Metabolism | "The composition of plasma radioactivity, following a single 200 mg oral dose of tritium-labeled Eulexin ® to normal adult volunteers, showed that Eulexin ® is rapidly and extensively metabolized, with Eulexin ® comprising only 2.5% of plasma radioactivity 1 hour after administration. At least six metabolites have been identified in plasma." |
| Excretion | "Eulexin ® and its metabolites are excreted mainly in the urine with only 4.2% of a single dose excreted in the feces over 72 hours." |

Source: [DailyMed: Eulexin (flutamide) prescribing information, Waylis Therapeutics LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0a905e25-42b6-4937-a689-f01a8f22e644), label version 2025-02-04; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-flutamide-1 -->

## Safety Considerations

- **Contraindications (knowledge graph, not label text)**: The knowledge graph links flutamide to contraindications in liver failure, liver disease, gallbladder disease, methemoglobinemia, sulfhemoglobinemia, hyperbilirubinemia (including hereditary forms and Gilbert syndrome), G6PD deficiency, glycogen storage disease, cystinuria, galactosemia, pyruvate dehydrogenase E3 deficiency, and methemoglobinemia due to methemoglobin reductase deficiency.
- **Hepatotoxicity**: The literature notes that some flutamide-treated patients developed severe hepatic dysfunction, with toxic metabolites proposed as the cause (PMID 16540588). Liver monitoring would be essential in any use.
- **Drug Interactions**: 100 interactions were identified. The two **Major** interactions in the listed results are **dolasetron** and **cisapride**. Most others are Moderate, including famotidine, loperamide, clarithromycin, levofloxacin, ondansetron, palonosetron, naltrexone, obeticholic acid, and several laxatives/bowel-preparation agents (bisacodyl, picosulfuric acid, polyethylene glycol, sodium sulfate, lactitol, lactulose, castor oil, glycerin). Metronidazole is Minor.

Please also refer to the package insert for full safety information.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The apparent evidence for broader categories mostly reflects flutamide's original prostate cancer use, not a new indication.

**To proceed, the following is needed:**
- A better-defined candidate indication. The most plausible are benign prostatic conditions (supported by small, older human BPH studies, PMIDs 1722793 and 1989458) and prostatic intraepithelial neoplasia chemoprevention (NCT00006214).
- Confirmation of flutamide's specific role in each prostate cancer trial before relying on the grading, since many trials matched through the broad condition category.
- Medsafe package insert warnings and contraindications (currently a blocking data gap).
- Mechanism of action data from DrugBank.
- A hepatotoxicity monitoring and risk-benefit plan, and an assessment of whether any regulatory pathway exists.

<!-- review:begin nz-lic-20261106-flutamide-1 -->

> **Review correction (2026-11-06)**: Originally stated: "A hepatotoxicity monitoring and risk-benefit plan, and an assessment of whether any regulatory pathway exists given that both licences are cancelled." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-flutamide-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "given that both licences are cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-20 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [ChEMBL CHEMBL806 (flutamide): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL806) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Eulexin (flutamide) prescribing information, Waylis Therapeutics LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0a905e25-42b6-4937-a689-f01a8f22e644) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Flutamin added as a quotation | Added a sourced section | [Flutamin — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/f/Flutamintab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

